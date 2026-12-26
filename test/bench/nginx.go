package main

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/shahpriyansh04/project-mesh/test/harness"
)

const nginxConfig = `daemon off;
%[4]sworker_processes auto;
pid %[1]s/nginx.pid;
error_log %[1]s/error.log warn;
events { worker_connections 4096; }
http {
  access_log off;
  client_body_temp_path %[1]s/body;
  proxy_temp_path %[1]s/proxy;
  fastcgi_temp_path %[1]s/fastcgi;
  uwsgi_temp_path %[1]s/uwsgi;
  scgi_temp_path %[1]s/scgi;
  upstream echo { server 127.0.0.1:%[3]d; keepalive 64; }
  server {
    listen 127.0.0.1:%[2]d;
    location /echo/ {
      proxy_pass http://echo/;
      proxy_http_version 1.1;
      proxy_set_header Connection "";
    }
  }
}
`

// startNginx runs Nginx as a reverse proxy with kept-alive connections in front
// of the service on port, and returns the URL of the service behind it.
func startNginx(tb harness.TB, path string, port int) string {
	tb.Helper()
	dir := tb.TempDir()
	listen, err := harness.FreePort()
	if err != nil {
		tb.Fatalf("%v", err)
	}
	user := ""
	if os.Geteuid() == 0 { // the default user could not enter the directory
		user = "user root;\n"
	}
	conf := filepath.Join(dir, "nginx.conf")
	text := fmt.Sprintf(nginxConfig, filepath.ToSlash(dir), listen, port, user)
	if err := os.WriteFile(conf, []byte(text), 0o600); err != nil {
		tb.Fatalf("write the Nginx config: %v", err)
	}
	log, err := os.Create(filepath.Join(dir, "output.log")) //nolint:gosec // in our temporary directory
	if err != nil {
		tb.Fatalf("create the Nginx log: %v", err)
	}
	cmd := exec.CommandContext(tb.Context(), path, "-p", dir, "-c", conf) //nolint:gosec // nginx as installed by the developer
	cmd.Stdout, cmd.Stderr = log, log
	// An interrupt lets the master stop its workers; a kill would leave them.
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 10 * time.Second
	if err := cmd.Start(); err != nil {
		tb.Fatalf("start Nginx: %v", err)
	}
	tb.Cleanup(func() {
		_ = cmd.Cancel() // it may have ended already
		_ = cmd.Wait()   // interrupted on purpose
		_ = log.Close()  // only written by Nginx
	})
	base := fmt.Sprintf("http://127.0.0.1:%d/echo", listen)
	client := &http.Client{Timeout: time.Second}
	harness.Eventually(tb, 20*time.Second, "Nginx answers", func() error {
		resp, err := harness.SendTo(tb.Context(), client, base, harness.Request{Method: http.MethodGet, Path: "/health"})
		if err == nil && resp.Status != http.StatusOK {
			err = fmt.Errorf("status %d", resp.Status)
		}
		return err
	})
	return base
}
