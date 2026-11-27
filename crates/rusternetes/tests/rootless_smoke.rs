//! A quick check that a rootless node runs what a real workload needs.
//!
//! It starts the `rusternetes` binary as its own user with the Docker API
//! of rootless Podman (or Docker) as the container runtime, then checks one
//! thing at a time, each with its own failure message: HTTP and TCP probes
//! and `localhost` inside a pod, port-forward to a pod, a UDP host port
//! answered both ways, a hostPath, pod-to-pod traffic, `exec` with stdin, a
//! claim that keeps its data, `exec` and `logs`, a pod deleted and
//! re-created under the same name next to a pod whose name ends like it, a
//! claim's volume reclaimed once the claim is deleted, and (when asked) a
//! pull from a plain-HTTP local registry.
//!
//! It is ignored by default because it needs a container runtime and
//! `kubectl` on `PATH`:
//!
//! ```text
//! systemctl --user start podman.socket
//! cargo test -p rusternetes --test rootless_smoke -- --ignored --nocapture
//! ```
//!
//! `DOCKER_HOST` picks the runtime; without it the rootless Podman socket is
//! used when there is one. `RUSTERNETES_SMOKE_REGISTRY_IMAGE` names an image
//! on a plain-HTTP registry to pull (for example
//! `localhost:5000/faultline-k8s:latest`; the image needs `sh`).
//! `RUSTERNETES_SMOKE_ROOT` sets the test directory and
//! `RUSTERNETES_SMOKE_KEEP=1` keeps it; it is also kept when a check fails.
//!
//! Port-forward is checked with the `v4.channel.k8s.io` WebSocket protocol:
//! upstream `kubectl port-forward` speaks SPDY, which rusternetes does not.
//!
//! At the end it deletes the test's pods and checks that the node removes
//! their containers (found by the `io.kubernetes.pod.uid` label the kubelet
//! sets), removing any it left behind. An exited container the test makes
//! before the node starts, named like a pod's, must still be there: the node
//! only touches containers it made.

use anyhow::{bail, Context, Result};
use serde_json::Value;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io::Write;
use std::net::{TcpListener, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

const NAMESPACE: &str = "rusternetes-smoke";
const BUSYBOX: &str = "docker.io/library/busybox:latest";
const POLL: Duration = Duration::from_millis(500);
/// Long enough for a first image pull.
const START_TIMEOUT: Duration = Duration::from_secs(120);

#[test]
#[ignore = "needs a container runtime and kubectl; run with --ignored"]
fn a_rootless_node_runs_a_workload() {
    let root = std::env::var_os("RUSTERNETES_SMOKE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("rusternetes-smoke-{}", std::process::id()))
        });
    let bystander = match make_bystander() {
        Ok(name) => name,
        Err(error) => panic!("{error:#}"),
    };
    let cluster = match Cluster::start(&root) {
        Ok(cluster) => cluster,
        Err(error) => {
            let _ = remove_container(&bystander);
            panic!("{error:#}\n(test directory: {})", root.display())
        }
    };
    let result = checks(&cluster).and(cluster.stop()).and(step(
        "the node leaves alone a container it did not make",
        || bystander_survived(&bystander),
    ));
    match result {
        Ok(()) if std::env::var_os("RUSTERNETES_SMOKE_KEEP").is_none() => {
            let _ = std::fs::remove_dir_all(&root);
        }
        Ok(()) => {}
        Err(error) => panic!(
            "{error:#}\n(test directory with cluster.log: {})",
            root.display()
        ),
    }
}

fn checks(cluster: &Cluster) -> Result<()> {
    step(
        "HTTP and TCP probes pass and localhost resolves in a pod",
        || {
            cluster.apply(&web_pod())?;
            cluster.wait_ready("web")?;
            // The liveness probe fails three times in three seconds when the
            // node cannot reach the pod's address: give it that long.
            std::thread::sleep(Duration::from_secs(4));
            let status = cluster.pod_status("web")?;
            if status["containerStatuses"][0]["restartCount"] != 0 {
                bail!("web restarted: its TCP liveness probe failed: {status}");
            }
            let hosts = cluster.exec("web", &["cat", "/etc/hosts"])?;
            if !hosts.contains("localhost") {
                bail!("/etc/hosts in the pod has no localhost entry:\n{hosts}");
            }
            Ok(())
        },
    )?;

    step("port-forward reaches a pod", || {
        let body = cluster.port_forward_get("web", 8080)?;
        expect_text(&body, "hello-web", "the page fetched through port-forward")
    })?;

    step(
        "a UDP host port reaches a pod and carries its reply",
        || {
            let port = free_udp_port()?;
            cluster.apply(&udp_echo_pod(port))?;
            cluster.wait_ready("echo")?;
            udp_exchange(port, Duration::from_secs(30))
        },
    )?;

    step("a pod reaches another by its pod IP", || {
        cluster.apply(&sleeper_pod("client"))?;
        cluster.wait_ready("client")?;
        let ip = cluster.pod_ip("web")?;
        let body = cluster.exec("client", &["wget", "-qO-", &format!("http://{ip}:8080/")])?;
        expect_text(&body, "hello-web", "the page served by web")
    })?;

    step("exec passes stdin through and ends it", || {
        let counted = cluster.exec_with_stdin("client", &["wc", "-l"], "a\nb\nc\n")?;
        expect_text(&counted, "3", "the line count of the input")
    })?;

    step(
        "a pod writes to a hostPath, and logs show its output",
        || {
            let dir = cluster.root.join("hostpath");
            std::fs::create_dir_all(&dir)?;
            label_for_containers(&dir)?;
            cluster.apply(&run_once_pod(
                "writer",
                "echo written > /data/out && echo wrote the file",
                &format!(
                    "hostPath: {{path: \"{}\", type: DirectoryOrCreate}}",
                    dir.display()
                ),
            ))?;
            cluster.wait_succeeded("writer")?;
            let written = std::fs::read_to_string(dir.join("out"))
                .context("the pod's file is not in the hostPath directory")?;
            expect_text(&written, "written", "the hostPath file")?;
            expect_text(
                &cluster.logs("writer")?,
                "wrote the file",
                "the writer's logs",
            )
        },
    )?;

    step("a claim binds and keeps its data for the next pod", || {
        cluster.apply(CLAIM)?;
        let claim = "persistentVolumeClaim: {claimName: data}";
        cluster.apply(&run_once_pod("claim-writer", "echo kept > /data/f", claim))?;
        cluster.wait_succeeded("claim-writer")?;
        let phase = cluster.kubectl(&["get", "pvc", "data", "-o", "jsonpath={.status.phase}"])?;
        if phase != "Bound" {
            bail!("claim data is {phase:?}, not Bound");
        }
        cluster.apply(&run_once_pod("claim-reader", "cat /data/f", claim))?;
        cluster.wait_succeeded("claim-reader")?;
        expect_text(
            &cluster.logs("claim-reader")?,
            "kept",
            "the claim-reader's logs",
        )
    })?;

    step("a deleted claim's provisioned volume is reclaimed", || {
        let volume =
            cluster.kubectl(&["get", "pvc", "data", "-o", "jsonpath={.spec.volumeName}"])?;
        let path = PathBuf::from(cluster.kubectl(&[
            "get",
            "pv",
            &volume,
            "-o",
            "jsonpath={.spec.hostPath.path}",
        ])?);
        if !path.is_dir() {
            bail!("volume {volume} has no directory at {}", path.display());
        }
        cluster.kubectl(&[
            "delete",
            "pod",
            "claim-writer",
            "claim-reader",
            "--wait=true",
            "--timeout=60s",
        ])?;
        cluster.kubectl(&["delete", "pvc", "data", "--wait=true", "--timeout=60s"])?;
        wait_until(
            &format!("volume {volume} to be reclaimed"),
            Duration::from_secs(90),
            || {
                let gone = cluster
                    .kubectl(&["get", "pv", &volume, "--ignore-not-found", "-o", "name"])?
                    .trim()
                    .is_empty();
                Ok(gone && !path.exists())
            },
        )
    })?;

    step("a pod deleted and re-created under its name starts", || {
        // my-web's containers start with "my-web_", which ends like web's
        // "web_": re-creating web must leave it alone.
        cluster.apply(&sleeper_pod("my-web"))?;
        cluster.wait_ready("my-web")?;
        let uid_of =
            |pod: &str| cluster.kubectl(&["get", "pod", pod, "-o", "jsonpath={.metadata.uid}"]);
        let neighbour = uid_of("my-web")?;
        let before = uid_of("web")?;
        // web ignores SIGTERM, so its old container is still stopping when
        // the new pod arrives: the node must tell the two apart.
        cluster.kubectl(&["delete", "pod", "web", "--wait=true", "--timeout=60s"])?;
        cluster.apply(&web_pod())?;
        cluster.wait_ready("web")?;
        let after = cluster.kubectl(&["get", "pod", "web", "-o", "jsonpath={.metadata.uid}"])?;
        if before == after {
            bail!("web still has its old uid {before}");
        }
        let body = cluster.exec("web", &["wget", "-qO-", "http://localhost:8080/"])?;
        expect_text(&body, "hello-web", "the re-created web's page")?;
        let status = cluster.pod_status("my-web")?;
        let restarts = &status["containerStatuses"][0]["restartCount"];
        if uid_of("my-web")? != neighbour || restarts != 0 {
            bail!("re-creating web disturbed my-web: {status}");
        }
        cluster.wait_ready("my-web")
    })?;

    match std::env::var("RUSTERNETES_SMOKE_REGISTRY_IMAGE") {
        Ok(image) => step(
            &format!("an image pulls from a plain-HTTP registry ({image})"),
            || {
                let pod = run_once_pod("pulled", "true", "emptyDir: {}")
                    .replace(BUSYBOX, &image)
                    .replace("IfNotPresent", "Always");
                cluster.apply(&pod)?;
                cluster.wait_succeeded("pulled")
            },
        )?,
        Err(_) => println!("skip: set RUSTERNETES_SMOKE_REGISTRY_IMAGE to check a registry pull"),
    }
    Ok(())
}

fn step(name: &str, check: impl FnOnce() -> Result<()>) -> Result<()> {
    let started = Instant::now();
    check().with_context(|| format!("check failed: {name}"))?;
    println!("ok: {name} ({:.1}s)", started.elapsed().as_secs_f64());
    Ok(())
}

fn expect_text(text: &str, wanted: &str, what: &str) -> Result<()> {
    if !text.contains(wanted) {
        bail!("{what} does not contain {wanted:?}: {text:?}");
    }
    Ok(())
}

/// Kubernetes leaves a hostPath's SELinux label alone, so on an enforcing
/// host the directory must already carry a label containers may write.
fn label_for_containers(dir: &Path) -> Result<()> {
    let enforcing =
        std::fs::read_to_string("/sys/fs/selinux/enforce").is_ok_and(|mode| mode.trim() == "1");
    if !enforcing {
        return Ok(());
    }
    let status = Command::new("chcon")
        .args(["-t", "container_file_t"])
        .arg(dir)
        .status()
        .context("cannot run chcon")?;
    if !status.success() {
        bail!(
            "cannot label {} container_file_t for the hostPath check",
            dir.display()
        );
    }
    Ok(())
}

/// A web server that ignores SIGTERM (it runs as the container's PID 1).
fn web_pod() -> String {
    format!(
        r#"apiVersion: v1
kind: Pod
metadata: {{name: web}}
spec:
  terminationGracePeriodSeconds: 10
  containers:
  - name: web
    image: {BUSYBOX}
    imagePullPolicy: IfNotPresent
    command: [sh, -c, "mkdir -p /www && echo hello-web > /www/index.html && exec httpd -f -p 8080 -h /www"]
    readinessProbe:
      httpGet: {{path: /, port: 8080}}
      periodSeconds: 1
    livenessProbe:
      tcpSocket: {{port: 8080}}
      periodSeconds: 1
      failureThreshold: 3
"#
    )
}

/// Answers each datagram on UDP 7500 with `pong`, published on the host at
/// `host_port`. Busybox `nc` replies to the first sender and exits after a
/// second of quiet, so the loop starts a fresh one for the next.
fn udp_echo_pod(host_port: u16) -> String {
    format!(
        r#"apiVersion: v1
kind: Pod
metadata: {{name: echo}}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: {BUSYBOX}
    imagePullPolicy: IfNotPresent
    command: [sh, -c, "while true; do echo pong | nc -u -l -p 7500 -w 1; done"]
    ports:
    - {{containerPort: 7500, hostPort: {host_port}, protocol: UDP}}
"#
    )
}

fn free_udp_port() -> Result<u16> {
    Ok(UdpSocket::bind("127.0.0.1:0")?.local_addr()?.port())
}

/// Send `ping` to the host port until `pong` comes back. A datagram can be
/// lost while the port is still being set up, or while the pod's listener
/// starts over, so each try uses a fresh socket.
fn udp_exchange(port: u16, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    let mut last = String::from("no reply");
    while Instant::now() < deadline {
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;
        socket.send_to(b"ping\n", ("127.0.0.1", port))?;
        let mut reply = [0u8; 64];
        match socket.recv_from(&mut reply) {
            Ok((n, _)) if reply[..n].starts_with(b"pong") => return Ok(()),
            Ok((n, _)) => last = format!("reply {:?}", String::from_utf8_lossy(&reply[..n])),
            Err(error) => last = error.to_string(),
        }
    }
    bail!("no pong on UDP 127.0.0.1:{port} within {timeout:?} (last: {last})")
}

fn sleeper_pod(name: &str) -> String {
    format!(
        r#"apiVersion: v1
kind: Pod
metadata: {{name: {name}}}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: {BUSYBOX}
    imagePullPolicy: IfNotPresent
    command: [sleep, "3600"]
"#
    )
}

/// A pod that runs `script` once with `volume` mounted at `/data`.
fn run_once_pod(name: &str, script: &str, volume: &str) -> String {
    format!(
        r#"apiVersion: v1
kind: Pod
metadata: {{name: {name}}}
spec:
  restartPolicy: Never
  containers:
  - name: main
    image: {BUSYBOX}
    imagePullPolicy: IfNotPresent
    command: [sh, -c, "{script}"]
    volumeMounts: [{{name: data, mountPath: /data}}]
  volumes:
  - name: data
    {volume}
"#
    )
}

const CLAIM: &str = r#"apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: data}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 10Mi}}
"#;

struct Cluster {
    root: PathBuf,
    kubeconfig: PathBuf,
    api_port: u16,
    node: Child,
    /// Every pod the test waited on, by uid, to find their containers later.
    pods: RefCell<BTreeSet<String>>,
}

impl Cluster {
    fn start(root: &Path) -> Result<Self> {
        std::fs::create_dir_all(root)
            .with_context(|| format!("cannot create {}", root.display()))?;
        let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let log = std::fs::File::create(root.join("cluster.log"))?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_rusternetes"));
        command
            .arg("--data-dir")
            .arg(root.join("data.db"))
            .arg("--volume-dir")
            .arg(root.join("volumes"))
            .arg("--bind-address")
            .arg(format!("127.0.0.1:{port}"))
            .args([
                "--tls",
                "--skip-auth",
                "--disable-proxy",
                "--pod-prefer-cluster-dns",
            ])
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        if std::env::var_os("DOCKER_HOST").is_none() {
            if let Some(socket) = std::env::var_os("XDG_RUNTIME_DIR")
                .map(|dir| PathBuf::from(dir).join("podman/podman.sock"))
                .filter(|socket| socket.exists())
            {
                command.env("DOCKER_HOST", format!("unix://{}", socket.display()));
            }
        }
        let node = command.spawn().context("cannot start rusternetes")?;

        let kubeconfig = root.join("kubeconfig");
        std::fs::write(
            &kubeconfig,
            format!(
                r#"apiVersion: v1
kind: Config
clusters:
- name: smoke
  cluster: {{server: "https://127.0.0.1:{port}", insecure-skip-tls-verify: true}}
users:
- name: dev
  user: {{token: dev}}
contexts:
- name: smoke
  context: {{cluster: smoke, user: dev, namespace: {NAMESPACE}}}
current-context: smoke
"#
            ),
        )?;
        let mut cluster = Self {
            root: root.to_path_buf(),
            kubeconfig,
            api_port: port,
            node,
            pods: RefCell::default(),
        };
        cluster.wait_for_node()?;
        Ok(cluster)
    }

    fn wait_for_node(&mut self) -> Result<()> {
        wait_until("the node to turn Ready", START_TIMEOUT, || {
            if let Some(status) = self.node.try_wait()? {
                bail!("rusternetes exited ({status}); see cluster.log");
            }
            let Ok(nodes) = self.kubectl(&["get", "nodes", "-o", "json"]) else {
                return Ok(false);
            };
            let nodes: Value = serde_json::from_str(&nodes)?;
            Ok(nodes["items"].as_array().into_iter().flatten().any(|node| {
                node["status"]["conditions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|c| c["type"] == "Ready" && c["status"] == "True")
            }))
        })?;
        self.kubectl(&["create", "namespace", NAMESPACE])?;
        wait_until(
            "the namespace's default service account",
            START_TIMEOUT,
            || Ok(self.kubectl(&["get", "serviceaccount", "default"]).is_ok()),
        )
    }

    /// Delete the test's pods while the node still runs, check that the node
    /// removed their containers, then stop it. Containers it left behind are
    /// removed here so the host stays clean, and the check fails.
    fn stop(mut self) -> Result<()> {
        let deleted = self.kubectl(&[
            "delete",
            "namespace",
            NAMESPACE,
            "--wait=true",
            "--timeout=90s",
        ]);
        let pods = self.pods.take();
        let mut left = Vec::new();
        // The kubelet stops a deleted pod's containers at once and its
        // container GC removes them on its next pass, once a minute.
        let removed = wait_until(
            "the node to remove the containers of deleted pods",
            Duration::from_secs(90),
            || {
                left = containers_of(&pods)?;
                Ok(left.is_empty())
            },
        );
        let _ = Command::new("kill")
            .arg(self.node.id().to_string())
            .status();
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline && !matches!(self.node.try_wait(), Ok(Some(_))) {
            std::thread::sleep(POLL);
        }
        if !matches!(self.node.try_wait(), Ok(Some(_))) {
            let _ = self.node.kill();
            let _ = self.node.wait();
        }
        // Remove what is left, a pod's sandbox last: the others join it.
        left.sort_by_key(|name| name.ends_with("_pause"));
        for name in &left {
            let _ = remove_container(name);
        }
        deleted.context("cannot delete the test namespace")?;
        removed.with_context(|| {
            format!(
                "check failed: the node removes a deleted pod's containers\nleft: {}",
                left.join(" ")
            )
        })
    }

    fn kubectl(&self, args: &[&str]) -> Result<String> {
        self.kubectl_with_input(args, None)
    }

    fn kubectl_with_input(&self, args: &[&str], input: Option<&str>) -> Result<String> {
        let mut child = Command::new("kubectl")
            .env("KUBECONFIG", &self.kubeconfig)
            .args(args)
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("cannot run kubectl; is it on PATH?")?;
        if let Some(input) = input {
            child
                .stdin
                .take()
                .expect("piped")
                .write_all(input.as_bytes())?;
        }
        let output = child.wait_with_output()?;
        if !output.status.success() {
            bail!(
                "kubectl {} failed: {}",
                args.join(" "),
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    fn apply(&self, manifest: &str) -> Result<()> {
        self.kubectl_with_input(&["apply", "-f", "-"], Some(manifest))
            .map(drop)
    }

    /// Fetch `/` from `port` of `pod` through the API server's port-forward.
    ///
    /// This speaks the `v4.channel.k8s.io` WebSocket protocol the API server
    /// serves: upstream `kubectl port-forward` needs SPDY, which rusternetes
    /// does not speak.
    fn port_forward_get(&self, pod: &str, port: u16) -> Result<String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(20),
                port_forward_get(self.api_port, pod, port),
            )
            .await
            .context("port-forward timed out")?
        })
    }

    /// `kubectl exec -i` with `input` on stdin. A command that reads to the
    /// end of its input only exits once the end of stdin reaches it, so a
    /// lost end of stream shows up as a timeout rather than a hung test.
    fn exec_with_stdin(&self, pod: &str, command: &[&str], input: &str) -> Result<String> {
        let mut child = Command::new("kubectl")
            .env("KUBECONFIG", &self.kubeconfig)
            .args(["exec", "-i", pod, "--"])
            .args(command)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("cannot run kubectl; is it on PATH?")?;
        // Dropping the pipe after writing ends kubectl's stdin.
        child
            .stdin
            .take()
            .expect("piped")
            .write_all(input.as_bytes())?;
        let deadline = Instant::now() + Duration::from_secs(30);
        while child.try_wait()?.is_none() {
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                bail!("kubectl exec -i {pod} did not finish after its stdin ended");
            }
            std::thread::sleep(POLL);
        }
        let output = child.wait_with_output()?;
        if !output.status.success() {
            bail!(
                "kubectl exec -i {pod} failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    fn exec(&self, pod: &str, command: &[&str]) -> Result<String> {
        let mut args = vec!["exec", pod, "--"];
        args.extend_from_slice(command);
        self.kubectl(&args)
    }

    fn logs(&self, pod: &str) -> Result<String> {
        self.kubectl(&["logs", pod])
    }

    fn pod_ip(&self, pod: &str) -> Result<String> {
        let ip = self.kubectl(&["get", "pod", pod, "-o", "jsonpath={.status.podIP}"])?;
        if ip.is_empty() {
            bail!("pod {pod} has no IP");
        }
        Ok(ip)
    }

    fn pod_status(&self, pod: &str) -> Result<Value> {
        let pod = self.kubectl(&["get", "pod", pod, "-o", "json"])?;
        let mut pod = serde_json::from_str::<Value>(&pod)?;
        if let Some(uid) = pod["metadata"]["uid"].as_str() {
            self.pods.borrow_mut().insert(uid.to_string());
        }
        Ok(pod["status"].take())
    }

    fn wait_ready(&self, pod: &str) -> Result<()> {
        self.wait_pod(pod, "Ready", |status| {
            status["conditions"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|c| c["type"] == "Ready" && c["status"] == "True")
        })
    }

    fn wait_succeeded(&self, pod: &str) -> Result<()> {
        self.wait_pod(pod, "Succeeded", |status| status["phase"] == "Succeeded")
    }

    /// Wait for `pod` to reach `done`, failing early once it has failed and
    /// saying what the pod showed either way.
    fn wait_pod(&self, pod: &str, what: &str, done: impl Fn(&Value) -> bool) -> Result<()> {
        let mut last = Value::Null;
        let waited = wait_until(&format!("pod {pod} to turn {what}"), START_TIMEOUT, || {
            let Ok(status) = self.pod_status(pod) else {
                return Ok(false);
            };
            if status["phase"] == "Failed" {
                bail!("pod {pod} failed");
            }
            last = status;
            Ok(done(&last))
        });
        waited.with_context(|| {
            let logs = self.logs(pod).unwrap_or_else(|error| format!("{error:#}"));
            format!(
                "pod {pod} status: {}\nlogs: {logs}",
                serde_json::to_string_pretty(&last["containerStatuses"]).unwrap_or_default()
            )
        })
    }
}

fn wait_until(what: &str, timeout: Duration, mut done: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if done()? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("gave up waiting {}s for {what}", timeout.as_secs());
        }
        std::thread::sleep(POLL);
    }
}

/// An exited container named the way the kubelet names a pod's, which the
/// node did not make.
fn make_bystander() -> Result<String> {
    let name = format!("smoke-bystander-{}_main", std::process::id());
    let output = Command::new(runtime_cli())
        .args(["run", "--name", &name, BUSYBOX, "true"])
        .output()
        .context("cannot run the container runtime's client")?;
    if !output.status.success() {
        bail!(
            "cannot make the container {name}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(name)
}

fn bystander_survived(name: &str) -> Result<()> {
    let output = Command::new(runtime_cli())
        .args(["ps", "-a", "--format", "{{.Names}}"])
        .output()
        .context("cannot list the runtime's containers")?;
    let there = String::from_utf8_lossy(&output.stdout)
        .lines()
        .any(|line| line == name);
    remove_container(name)?;
    if !there {
        bail!("the node removed {name}, which it did not make");
    }
    Ok(())
}

fn remove_container(name: &str) -> Result<()> {
    Command::new(runtime_cli())
        .args(["rm", "-f", "-t", "0", name])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .context("cannot run the container runtime's client")?;
    Ok(())
}

/// The command line client of the container runtime the node uses.
fn runtime_cli() -> &'static str {
    let on_path = |name: &str| {
        Command::new(name)
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    };
    if on_path("podman") {
        "podman"
    } else {
        "docker"
    }
}

/// The names of the runtime's containers that belong to `pods` (by uid).
fn containers_of(pods: &BTreeSet<String>) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for uid in pods {
        let output = Command::new(runtime_cli())
            .args(["ps", "-a", "--format", "{{.Names}}", "--filter"])
            .arg(format!("label=io.kubernetes.pod.uid={uid}"))
            .output()
            .context("cannot list the runtime's containers")?;
        if !output.status.success() {
            bail!(
                "cannot list the runtime's containers: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        names.extend(
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .map(String::from),
        );
    }
    Ok(names)
}

/// Send one HTTP/1.0 request to `port` of `pod` over a port-forward WebSocket
/// and return what came back on the port's data channel.
async fn port_forward_get(api_port: u16, pod: &str, port: u16) -> Result<String> {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::Message;

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate(provider)))
        .with_no_client_auth();
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", api_port)).await?;
    let stream = tokio_rustls::TlsConnector::from(Arc::new(tls))
        .connect("localhost".try_into()?, tcp)
        .await
        .context("TLS handshake with the API server")?;

    let mut request = format!(
        "wss://127.0.0.1:{api_port}/api/v1/namespaces/{NAMESPACE}/pods/{pod}/portforward?ports={port}"
    )
    .into_client_request()?;
    let headers = request.headers_mut();
    headers.insert("Sec-WebSocket-Protocol", "v4.channel.k8s.io".parse()?);
    headers.insert("Authorization", "Bearer dev".parse()?);
    let (mut socket, _) = tokio_tungstenite::client_async(request, stream)
        .await
        .context("cannot open the port-forward WebSocket")?;

    // Channel 0 carries the port's data and channel 1 its errors. The first
    // frame on each names the port.
    let mut announced = [false; 2];
    let mut data = Vec::new();
    let mut errors = String::new();
    let mut sent = false;
    while let Some(message) = socket.next().await {
        let frame = match message? {
            Message::Binary(frame) => frame,
            Message::Close(_) => break,
            _ => continue,
        };
        let Some((&channel, payload)) = frame.split_first() else {
            continue;
        };
        let channel = usize::from(channel);
        if channel > 1 {
            bail!("port-forward sent a frame on channel {channel}");
        }
        if !announced[channel] {
            announced[channel] = true;
            if payload != port.to_le_bytes() {
                bail!("port-forward named port {payload:?} on channel {channel}");
            }
        } else if channel == 0 {
            data.extend_from_slice(payload);
        } else {
            errors.push_str(&String::from_utf8_lossy(payload));
        }
        if announced == [true, true] && !sent {
            sent = true;
            let mut request = vec![0];
            request.extend_from_slice(b"GET / HTTP/1.0\r\nHost: localhost\r\n\r\n");
            socket.send(Message::Binary(request)).await?;
        }
    }
    if !errors.is_empty() {
        bail!("port-forward reported: {errors}");
    }
    if !sent {
        bail!("port-forward closed before it named the port");
    }
    Ok(String::from_utf8_lossy(&data).into_owned())
}

/// Accepts the node's self-signed certificate, as `insecure-skip-tls-verify`
/// does in the kubeconfig.
#[derive(Debug)]
struct AnyCertificate(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &[rustls::pki_types::CertificateDer<'_>],
        _: &rustls::pki_types::ServerName<'_>,
        _: &[u8],
        _: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
