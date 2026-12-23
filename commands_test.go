package mantle

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"regexp"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
)

// The key command must work before there are credentials, when Laravel won't
// build an application that broadcasts through reverb.
func TestTheKeyCommandRunsWithoutCredentials(t *testing.T) {
	options := laravel.Options{Env: config.NewEnv(map[string]string{"APP_ENV": "local", "BROADCAST_CONNECTION": "reverb"})}
	if os.Getenv("MANTLE_TEST_KEY") != "" {
		os.Args = []string{"app", "mantle:key"}
		Run(options)
		os.Exit(0)
	}

	if app, err := laravel.New(options); err == nil {
		app.Close()
		t.Fatal("the application was built without credentials, so this test proves nothing")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "MANTLE_TEST_KEY=1")
	output, err := cmd.CombinedOutput()
	if err != nil || !credentials.Match(output) {
		t.Errorf("got %q, %v", output, err)
	}
}

var credentials = regexp.MustCompile(`\AREVERB_APP_ID=[0-9a-f]{8}\nREVERB_APP_KEY=[0-9a-f]{32}\nREVERB_APP_SECRET=[0-9a-f]{64}\n\z`)

func TestTheKeyCommandPrintsNewCredentials(t *testing.T) {
	app := newApp(t, database(t), New(), nil)
	run := func() string {
		var output bytes.Buffer
		if err := app.Call(context.Background(), console.New(nil, &output, io.Discard), "mantle:key"); err != nil {
			t.Fatal(err)
		}

		return output.String()
	}

	first := run()
	if !credentials.MatchString(first) {
		t.Errorf("got %q", first)
	}
	if first == run() {
		t.Error("a second run printed the same credentials")
	}
}
