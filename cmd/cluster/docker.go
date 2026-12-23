package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// label marks everything a run creates. Should this process itself be killed
// with SIGKILL, find the leftovers with: docker ps -a --filter label=job-queue.cluster
const label = "job-queue.cluster"

// nodeBinary is where containers find this program.
const nodeBinary = "/usr/local/bin/cluster"

// docker drives the docker command line for one run.
type docker struct {
	run, image, bin string
	network, subnet string

	mu       sync.Mutex
	nextHost int
}

type node struct {
	name      string // also its hostname
	container string
	ip        string
}

func newDocker(ctx context.Context, image, bin string) (*docker, error) {
	d := &docker{run: fmt.Sprintf("%08x", rand.Uint32()), image: image, bin: bin, nextHost: 10}
	d.network = "jq-cluster-" + d.run
	if _, err := d.cmd(ctx, "image", "inspect", image); err != nil {
		if _, err := d.cmd(ctx, "pull", "-q", image); err != nil {
			return d, err
		}
	}
	// Fixed addresses need a subnet of our own. Docker refuses one that is taken.
	var err error
	for range 10 {
		d.subnet = fmt.Sprintf("10.%d.%d", 100+rand.IntN(100), rand.IntN(256))
		if _, err = d.cmd(ctx, "network", "create", "--label", label+"="+d.run, "--subnet", d.subnet+".0/24", d.network); err == nil {
			return d, nil
		}
	}
	return d, err
}

// cmd runs docker to the end even if ctx is cancelled meanwhile: a container
// whose creation was interrupted halfway could escape the cleanup.
func (d *docker) cmd(ctx context.Context, args ...string) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // a terminal's Ctrl-C is for this process alone
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(args[:min(3, len(args))], " "), err, bytes.TrimSpace(stderr.Bytes()))
	}
	return stdout.String(), nil
}

// start runs this program in a new container.
func (d *docker) start(ctx context.Context, name string, opts, env []string, args ...string) (*node, error) {
	return d.startWith(ctx, name, append(opts, "--entrypoint", nodeBinary), env, args...)
}

func (d *docker) startWith(ctx context.Context, name string, opts, env []string, args ...string) (*node, error) {
	d.mu.Lock()
	n := &node{name: name, container: d.network + "-" + name, ip: fmt.Sprintf("%s.%d", d.subnet, d.nextHost)}
	d.nextHost++ // never reused: a stale connection must not reach a newcomer
	d.mu.Unlock()
	return n, d.startAs(ctx, n, opts, env, args...)
}

func (d *docker) startAs(ctx context.Context, n *node, opts, env []string, args ...string) error {
	cmd := []string{"run", "-d", "--label", label + "=" + d.run, "--name", n.container, "--hostname", n.name,
		"--network", d.network, "--ip", n.ip, "--cap-add", "NET_ADMIN", // for the cut command
		"-v", d.bin + ":" + nodeBinary + ":ro"}
	for _, e := range env {
		cmd = append(cmd, "-e", e)
	}
	cmd = append(cmd, opts...)
	cmd = append(append(cmd, d.image), args...)
	_, err := d.cmd(ctx, cmd...)
	return err
}

func (d *docker) volume(ctx context.Context, name string) (string, error) {
	name = d.network + "-" + name
	_, err := d.cmd(ctx, "volume", "create", "--label", label+"="+d.run, name)
	return name, err
}

// exec runs this program inside a running container, as root.
func (d *docker) exec(ctx context.Context, n *node, args ...string) error {
	_, err := d.cmd(ctx, append([]string{"exec", "-u", "0", n.container, nodeBinary}, args...)...)
	return err
}

func (d *docker) kill(ctx context.Context, n *node) error {
	_, err := d.cmd(ctx, "kill", "-s", "KILL", n.container)
	return err
}

func (d *docker) stop(ctx context.Context, grace time.Duration, nodes ...*node) error {
	args := []string{"stop", "-t", strconv.Itoa(int(grace.Seconds()))}
	for _, n := range nodes {
		args = append(args, n.container)
	}
	_, err := d.cmd(ctx, args...)
	return err
}

func (d *docker) state(ctx context.Context, n *node) (running bool, exitCode int, err error) {
	out, err := d.cmd(ctx, "inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", n.container)
	if err != nil {
		return false, 0, err
	}
	_, err = fmt.Sscan(out, &running, &exitCode)
	return running, exitCode, err
}

func (d *docker) dumpLogs(w io.Writer) {
	ctx := context.Background()
	names, err := d.cmd(ctx, "ps", "-a", "--filter", "label="+label+"="+d.run, "--format", "{{.Names}}")
	if err != nil {
		return
	}
	for _, name := range strings.Fields(names) {
		// Both streams, except that the producer's stdout is its list of jobs.
		cmd := exec.Command("docker", "logs", "--tail", "40", name)
		cmd.Stderr = w
		if !strings.HasSuffix(name, "-producer") {
			cmd.Stdout = w
		}
		fmt.Fprintf(w, "---- last lines of %s\n", name)
		_ = cmd.Run()
	}
}

// cleanup removes what this run created, found by its label.
func (d *docker) cleanup() error {
	ctx := context.Background()
	var errs []error
	for _, kind := range []struct{ list, remove []string }{
		{[]string{"ps", "-aq"}, []string{"rm", "-f", "-v"}},
		{[]string{"network", "ls", "-q"}, []string{"network", "rm"}},
		{[]string{"volume", "ls", "-q"}, []string{"volume", "rm"}},
	} {
		out, err := d.cmd(ctx, append(kind.list, "--filter", "label="+label+"="+d.run)...)
		if ids := strings.Fields(out); err == nil && len(ids) > 0 {
			_, err = d.cmd(ctx, append(kind.remove, ids...)...)
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
