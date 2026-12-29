package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/skill"
)

func TestInstallRejectsSymlinkEscapeAndMissingManifest(t *testing.T) {
	root := t.TempDir()
	mgr, err := NewManager(filepath.Join(root, "installed"))
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(root, "bad-link")
	if err := os.MkdirAll(src, 0o755); err != nil {
		t.Fatal(err)
	}
	writePlugin(t, src, "linked")
	outside := filepath.Join(root, "secret.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(src, "leak")); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InstallLocal(src); err == nil {
		t.Fatal("expected symlink rejection")
	}
	if _, err := os.Stat(filepath.Join(mgr.Root(), "linked")); !os.IsNotExist(err) {
		t.Fatal("failed install left a plugin directory")
	}
	broken := filepath.Join(root, "no-manifest")
	if err := os.MkdirAll(broken, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(broken, "readme.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InstallLocal(broken); err == nil {
		t.Fatal("expected manifest error")
	}
}

func TestValidateRel(t *testing.T) {
	if err := ValidateRel("../x"); err == nil {
		t.Fatal("expected error")
	}
	if err := ValidateRel("skills/demo"); err != nil {
		t.Fatal(err)
	}
}

func TestInstallEnableResolveAndGitRevision(t *testing.T) {
	root := t.TempDir()
	mgr, err := NewManager(filepath.Join(root, "installed"))
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(root, "src")
	writePlugin(t, src, "demo")
	rec, err := mgr.InstallLocal(src)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Enabled || rec.Fingerprint == "" {
		t.Fatalf("%+v", rec)
	}
	if err := mgr.Enable("demo"); err != nil {
		t.Fatal(err)
	}
	got, err := mgr.Inspect("demo")
	if err != nil || !got.Enabled {
		t.Fatal(err, got.Enabled)
	}
	resolved, err := Resolve([]Record{got}, "error")
	if err != nil {
		t.Fatal(err)
	}
	if len(resolved.Components) < 4 {
		t.Fatalf("components %#v", resolved.Components)
	}
	gitSrc := filepath.Join(root, "git-src")
	writePlugin(t, gitSrc, "fromgit")
	run(t, gitSrc, "git", "init")
	run(t, gitSrc, "git", "config", "user.email", "test@example.com")
	run(t, gitSrc, "git", "config", "user.name", "test")
	run(t, gitSrc, "git", "add", ".")
	run(t, gitSrc, "git", "commit", "-m", "init")
	rev := strings.TrimSpace(runOut(t, gitSrc, "git", "rev-parse", "HEAD"))
	installed, err := mgr.InstallGit(context.Background(), gitSrc, rev)
	if err != nil {
		t.Fatal(err)
	}
	if installed.Revision != rev {
		t.Fatalf("revision %q want %q", installed.Revision, rev)
	}
	if err := mgr.Uninstall("demo"); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Inspect("demo"); err == nil {
		t.Fatal("expected uninstall")
	}
}

func TestInstallRollbackAndFailedUpdate(t *testing.T) {
	root := t.TempDir()
	mgr, err := NewManager(filepath.Join(root, "installed"))
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(root, "src")
	writePlugin(t, src, "demo")
	if err := os.WriteFile(filepath.Join(src, "VERSION"), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	copied := 0
	failCopy = func(string) error {
		copied++
		if copied > 1 {
			return errors.New("injected copy failure")
		}
		return nil
	}
	t.Cleanup(func() { failCopy = nil })
	if _, err := mgr.InstallLocal(src); err == nil {
		t.Fatal("expected mid-copy failure")
	}
	if _, err := os.Stat(filepath.Join(mgr.Root(), "demo")); !os.IsNotExist(err) {
		t.Fatal("partial install directory remains")
	}
	entries, err := os.ReadDir(mgr.Root())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".staging-") || entry.Name() == "demo" {
			t.Fatalf("leftover %s", entry.Name())
		}
	}
	if raw, err := os.ReadFile(filepath.Join(mgr.Root(), "installed.json")); err == nil && strings.Contains(string(raw), "demo") {
		t.Fatalf("install record written: %s", raw)
	}
	failCopy = nil
	orig, err := mgr.InstallLocal(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("demo"); err != nil {
		t.Fatal(err)
	}
	next := filepath.Join(root, "next")
	writePlugin(t, next, "demo")
	if err := os.WriteFile(filepath.Join(next, "VERSION"), []byte("2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(next, ".claude-plugin", "plugin.json"), []byte(`{"name":"demo","version":"9.9.9"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	copied = 0
	failCopy = func(string) error {
		copied++
		if copied > 1 {
			return errors.New("injected copy failure")
		}
		return nil
	}
	if _, err := mgr.UpdateLocal(next); err == nil {
		t.Fatal("expected failed update")
	}
	assertPreserved := func(wantEnabled bool) {
		t.Helper()
		got, err := mgr.Inspect("demo")
		if err != nil {
			t.Fatal(err)
		}
		if got.Version != "0.1.0" || got.Fingerprint != orig.Fingerprint || got.Enabled != wantEnabled {
			t.Fatalf("previous install not preserved: got %+v want version=0.1.0 fp=%s enabled=%v", got, orig.Fingerprint, wantEnabled)
		}
		body, err := os.ReadFile(filepath.Join(mgr.Root(), "demo", "VERSION"))
		if err != nil || string(body) != "1\n" {
			t.Fatalf("version file %q err %v", body, err)
		}
		assertNoStagingLeftovers(t, mgr.Root())
	}
	assertPreserved(true)

	// Updating an enabled plugin must be rejected and leave no staging leftovers.
	failCopy = nil
	if _, err := mgr.UpdateLocal(next); err == nil {
		t.Fatal("expected enabled update rejection")
	}
	assertPreserved(true)

	// Disable the plugin and exercise copy, directory replacement, and store rollback.
	if err := mgr.Disable("demo"); err != nil {
		t.Fatal(err)
	}
	copied = 0
	failCopy = func(string) error {
		copied++
		if copied > 1 {
			return errors.New("injected disabled update copy failure")
		}
		return nil
	}
	if _, err := mgr.UpdateLocal(next); err == nil {
		t.Fatal("expected copy failure on disabled update")
	}
	failCopy = nil
	assertPreserved(false)

	t.Cleanup(func() {
		failRename = nil
		failStore = nil
	})
	failRename = func(oldpath, newpath string) error {
		if strings.HasSuffix(newpath, ".bak") {
			return errors.New("injected backup rename failure")
		}
		return nil
	}
	if _, err := mgr.UpdateLocal(next); err == nil {
		t.Fatal("expected backup rename failure")
	}
	failRename = nil
	assertPreserved(false)

	failRename = func(oldpath, newpath string) error {
		if strings.Contains(filepath.Base(oldpath), ".staging-") {
			return errors.New("injected directory replace failure")
		}
		return nil
	}
	if _, err := mgr.UpdateLocal(next); err == nil {
		t.Fatal("expected staging-to-final rename failure")
	}
	failRename = nil
	assertPreserved(false)

	failStore = func(string) error {
		return errors.New("injected store write failure")
	}
	if _, err := mgr.UpdateLocal(next); err == nil {
		t.Fatal("expected store write failure")
	}
	failStore = nil
	assertPreserved(false)

	// Clean upgrade succeeds and stays disabled until explicitly enabled.
	updated, err := mgr.UpdateLocal(next)
	if err != nil {
		t.Fatalf("expected clean upgrade to succeed: %v", err)
	}
	if updated.Version != "9.9.9" || updated.Enabled || updated.Fingerprint == orig.Fingerprint {
		t.Fatalf("unexpected updated record: %+v", updated)
	}
	body, err := os.ReadFile(filepath.Join(mgr.Root(), "demo", "VERSION"))
	if err != nil || string(body) != "2\n" {
		t.Fatalf("updated version file %q err %v", body, err)
	}
	assertNoStagingLeftovers(t, mgr.Root())
}

func TestConflictPolicy(t *testing.T) {
	a := Record{Name: "a", Enabled: true, Components: []Component{{Kind: KindSkill, Name: "same", Path: "a"}}}
	b := Record{Name: "b", Enabled: true, Components: []Component{{Kind: KindSkill, Name: "same", Path: "b"}}}
	if _, err := Resolve([]Record{a, b}, "error"); err == nil {
		t.Fatal("expected conflict")
	}
	got, err := Resolve([]Record{a, b}, "latest")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Components) != 1 || got.Components[0].Path != "b" {
		t.Fatalf("%#v", got.Components)
	}
}

func writePlugin(t *testing.T, dir, name string) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.MkdirAll(filepath.Join(dir, ".claude-plugin"), 0o755))
	must(os.WriteFile(filepath.Join(dir, ".claude-plugin", "plugin.json"), []byte(`{"name":"`+name+`","version":"0.1.0","description":"demo"}`), 0o644))
	must(os.MkdirAll(filepath.Join(dir, "skills", "review"), 0o755))
	must(os.WriteFile(filepath.Join(dir, "skills", "review", "SKILL.md"), []byte("---\nname: review\ndescription: Review code\n---\nBe careful.\n"), 0o644))
	must(os.MkdirAll(filepath.Join(dir, "hooks"), 0o755))
	must(os.WriteFile(filepath.Join(dir, "hooks", "hooks.json"), []byte(`{"hooks":[{"event":"BeforeTool","command":"echo","args":["hi"],"blocking":true}]}`), 0o644))
	must(os.MkdirAll(filepath.Join(dir, "rules"), 0o755))
	must(os.WriteFile(filepath.Join(dir, "rules", "style.md"), []byte("Use short functions.\n"), 0o644))
	must(os.MkdirAll(filepath.Join(dir, "commands"), 0o755))
	must(os.WriteFile(filepath.Join(dir, "commands", "review.md"), []byte("Review the diff.\n"), 0o644))
	must(os.WriteFile(filepath.Join(dir, ".mcp.json"), []byte(`{"mcpServers":{"demo":{"command":"echo","args":["hi"]}}}`), 0o644))
}

func TestPluginComponentNamesDoNotCollide(t *testing.T) {
	root := t.TempDir()
	mgr, err := NewManager(root)
	if err != nil {
		t.Fatal(err)
	}
	a := filepath.Join(root, "a-src")
	b := filepath.Join(root, "b-src")
	writePlugin(t, a, "alpha")
	writePlugin(t, b, "beta")
	if err := os.RemoveAll(filepath.Join(b, "skills")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(b, "rules")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(b, "commands")); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InstallLocal(a); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InstallLocal(b); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("alpha"); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("beta"); err != nil {
		t.Fatal(err)
	}
	records := []Record{}
	for _, name := range []string{"alpha", "beta"} {
		rec, err := mgr.Inspect(name)
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, rec)
	}
	resolved, err := Resolve(records, "error")
	if err != nil {
		t.Fatal(err)
	}
	var sawAlpha, sawBeta bool
	for _, comp := range resolved.Components {
		if comp.Kind == KindHook && comp.Name == "alpha/hooks" {
			sawAlpha = true
		}
		if comp.Kind == KindMCP && comp.Name == "beta/demo" {
			sawBeta = true
		}
	}
	if !sawAlpha || !sawBeta {
		t.Fatalf("components %#v", resolved.Components)
	}
	if len(resolved.DiscoveryOnly) != 0 {
		t.Fatalf("discovery %#v", resolved.DiscoveryOnly)
	}
}

func run(t *testing.T, dir, name string, args ...string) {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", name, args, err, out)
	}
}

func runOut(t *testing.T, dir, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v\n%s", name, err, out)
	}
	return string(out)
}

func TestCommandWholeArgumentsAreLiteral(t *testing.T) {
	path := filepath.Join(t.TempDir(), "find.md")
	if err := os.WriteFile(path, []byte("---\nargument-hint: query\n---\nFind $ARGUMENTS."), 0644); err != nil {
		t.Fatal(err)
	}
	d, err := ParseDefinition(Component{Kind: KindCommand, Name: "find", Path: path})
	if err != nil {
		t.Fatal(err)
	}
	got, err := d.Render(map[string]string{"ARGUMENTS": "{{unexpanded}}"})
	if err != nil || got != "Find {{unexpanded}}." || d.ArgumentHint != "query" {
		t.Fatalf("render %q hint %q: %v", got, d.ArgumentHint, err)
	}
}

func TestPreparedUninstallProtectsNewerInstall(t *testing.T) {
	root := t.TempDir()
	mgr, err := NewManager(root)
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewManager(root)
	if err != nil {
		t.Fatal(err)
	}
	source := t.TempDir()
	writePlugin(t, source, "fixture")
	record, err := mgr.InstallLocal(source)
	if err != nil {
		t.Fatal(err)
	}
	first, err := mgr.PrepareChange(record.Name, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Enable(record.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Commit(); err == nil {
		t.Fatal("stale candidate replaced a newer enable")
	}
	if got, err := mgr.Inspect(record.Name); err != nil || !got.Enabled {
		t.Fatalf("newer metadata was lost: %v %v", got, err)
	}

	current, err := mgr.PrepareChange(record.Name, nil)
	if err != nil {
		t.Fatal(err)
	}
	reclaim, err := current.Commit()
	if err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(root, record.Name, ".claude-plugin", "plugin.json")
	if _, err := os.Stat(bundle); err != nil {
		t.Fatalf("old bundle disappeared before runtime cleanup: %v", err)
	}
	if _, err := other.InstallLocal(source); err != nil {
		t.Fatal(err)
	}
	if err := reclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(bundle); err != nil {
		t.Fatalf("cleanup removed a reinstalled bundle: %v", err)
	}
}

func TestComponentIDAndResolveWithOptions(t *testing.T) {
	// ParseComponentID and ComponentRef across all 6 component kinds.
	cases := []struct {
		plugin string
		comp   Component
		want   string
	}{
		{"demo", Component{Kind: KindSkill, Name: "review"}, "demo/skill/review"},
		{"demo", Component{Kind: KindRule, Name: "review"}, "demo/rule/review"},
		{"demo", Component{Kind: KindCommand, Name: "review"}, "demo/command/review"},
		{"demo", Component{Kind: KindAgent, Name: "review"}, "demo/agent/review"},
		{"demo", Component{Kind: KindHook, Name: "demo/hooks"}, "demo/hook/hooks"},
		{"demo", Component{Kind: KindMCP, Name: "demo/review"}, "demo/mcp/review"},
	}
	for _, tc := range cases {
		id := ComponentRef(tc.plugin, tc.comp)
		if id.String() != tc.want || !id.Valid() {
			t.Fatalf("ComponentRef(%s, %+v) = %q valid=%v, want %q", tc.plugin, tc.comp, id.String(), id.Valid(), tc.want)
		}
		parsed, err := ParseComponentID(tc.want)
		if err != nil || parsed != id {
			t.Fatalf("ParseComponentID(%q) = (%+v, %v), want %+v", tc.want, parsed, err, id)
		}
	}
	for _, bad := range []string{"", "demo", "demo/skill", "demo/bogus/x", "../x/skill/a", "demo/skill/"} {
		if _, err := ParseComponentID(bad); err == nil {
			t.Fatalf("expected ParseComponentID(%q) error", bad)
		}
	}

	alpha := Record{
		Name:    "alpha",
		Enabled: true,
		Components: []Component{
			{Kind: KindSkill, Name: "review", Path: "/a/skills/review"},
			{Kind: KindCommand, Name: "review", Path: "/a/commands/review.md"},
			{Kind: KindRule, Name: "review", Path: "/a/rules/review.md"},
			{Kind: KindHook, Name: "alpha/hooks", Path: "/a/hooks/hooks.json"},
			{Kind: KindMCP, Name: "alpha/api", Path: "/a/.mcp.json"},
		},
	}
	beta := Record{
		Name:    "beta",
		Enabled: true,
		Components: []Component{
			{Kind: KindSkill, Name: "review", Path: "/b/skills/review"},
			{Kind: KindRule, Name: "extra", Path: "/b/rules/extra.md"},
		},
	}
	disabledParent := Record{
		Name:    "off",
		Enabled: false,
		Components: []Component{
			{Kind: KindSkill, Name: "secret", Path: "/off/skills/secret"},
		},
	}

	// Cross-plugin conflict fails under "error" when both alpha/skill/review and beta/skill/review are selected.
	if _, err := ResolveWithOptions([]Record{alpha, beta}, ResolveOptions{Policy: "error"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}

	// Disabling beta/skill/review resolves the conflict, keeps beta/rule/extra,
	// distinguishes same-name different-kind in alpha, honors parent disable over
	// explicit true, and applies Authorize only to selected winners.
	var authorized []string
	res, err := ResolveWithOptions([]Record{alpha, beta, disabledParent}, ResolveOptions{
		Policy: "error",
		Components: map[string]bool{
			"beta/skill/review":  false,
			"alpha/rule/review":  false,
			"alpha/hook/hooks":   true,
			"off/skill/secret":   true, // parent is disabled; must stay inactive
			"alpha/command/review": true,
		},
		Authorize: func(c Component) (ComponentReason, error) {
			authorized = append(authorized, c.ComponentID().String())
			if c.Kind == KindHook {
				return ReasonUnauthorizedHook, nil
			}
			if c.Kind == KindMCP {
				return ReasonUnauthorizedMCP, nil
			}
			return ReasonActive, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Plugins) != 2 {
		t.Fatalf("enabled plugins: %+v", res.Plugins)
	}
	// Disabled components and disabled parent must never be passed to Authorize.
	for _, seen := range authorized {
		if seen == "beta/skill/review" || seen == "alpha/rule/review" || seen == "off/skill/secret" {
			t.Fatalf("inactive component reached Authorize: %s", seen)
		}
	}
	// Active components: alpha/command/review, beta/rule/extra, alpha/skill/review.
	var activeIDs []string
	for _, c := range res.Components {
		activeIDs = append(activeIDs, c.ComponentID().String())
	}
	wantActive := []string{"alpha/command/review", "beta/rule/extra", "alpha/skill/review"}
	if strings.Join(activeIDs, ",") != strings.Join(wantActive, ",") {
		t.Fatalf("active components = %v, want %v", activeIDs, wantActive)
	}

	assertStatus := func(rawID string, wantPluginEnabled, wantSelected, wantEnabled bool, wantReason ComponentReason) {
		t.Helper()
		id, err := ParseComponentID(rawID)
		if err != nil {
			t.Fatal(err)
		}
		st, ok := res.Status(id)
		if !ok {
			t.Fatalf("missing status for %s", rawID)
		}
		if st.PluginEnabled != wantPluginEnabled || st.Selected != wantSelected || st.Enabled != wantEnabled || st.Reason != wantReason {
			t.Fatalf("status %s = %+v, want pluginEnabled=%v selected=%v enabled=%v reason=%q",
				rawID, st, wantPluginEnabled, wantSelected, wantEnabled, wantReason)
		}
	}
	assertStatus("alpha/skill/review", true, true, true, ReasonActive)
	assertStatus("alpha/command/review", true, true, true, ReasonActive)
	assertStatus("alpha/rule/review", true, false, false, ReasonComponentDisabled)
	assertStatus("alpha/hook/hooks", true, true, false, ReasonUnauthorizedHook)
	assertStatus("alpha/mcp/api", true, true, false, ReasonUnauthorizedMCP)
	assertStatus("beta/skill/review", true, false, false, ReasonComponentDisabled)
	assertStatus("beta/rule/extra", true, true, true, ReasonActive)
	assertStatus("off/skill/secret", false, false, false, ReasonPluginDisabled)

	// Under "latest" conflict policy, alpha/skill/review is shadowed by beta/skill/review.
	latest, err := ResolveWithOptions([]Record{alpha, beta}, ResolveOptions{Policy: "latest"})
	if err != nil {
		t.Fatal(err)
	}
	idAlphaSkill, _ := ParseComponentID("alpha/skill/review")
	idBetaSkill, _ := ParseComponentID("beta/skill/review")
	if st, ok := latest.Status(idAlphaSkill); !ok || st.Enabled || st.Reason != ReasonConflictShadowed {
		t.Fatalf("alpha skill status = %+v ok=%v", st, ok)
	}
	if st, ok := latest.Status(idBetaSkill); !ok || !st.Enabled || st.Reason != ReasonActive {
		t.Fatalf("beta skill status = %+v ok=%v", st, ok)
	}
}

func assertNoStagingLeftovers(t *testing.T, root string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".staging-") || strings.HasSuffix(name, ".bak") || strings.HasSuffix(name, ".tmp") {
			t.Fatalf("leftover temporary entry in %s: %s", root, name)
		}
	}
}

func writeVersionedPlugin(t *testing.T, dir, name, version, marker string) {
	t.Helper()
	writePlugin(t, dir, name)
	if err := os.WriteFile(filepath.Join(dir, ".claude-plugin", "plugin.json"), []byte(`{"name":"`+name+`","version":"`+version+`","description":"demo"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "MARKER"), []byte(marker), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestStagedConcurrentRacesWithTwoManagers(t *testing.T) {
	newManagers := func(t *testing.T) (string, *Manager, *Manager) {
		t.Helper()
		root := filepath.Join(t.TempDir(), "installed")
		m1, err := NewManager(root)
		if err != nil {
			t.Fatal(err)
		}
		m2, err := NewManager(root)
		if err != nil {
			t.Fatal(err)
		}
		return root, m1, m2
	}

	t.Run("enable_after_check", func(t *testing.T) {
		root, m1, m2 := newManagers(t)
		v1 := filepath.Join(t.TempDir(), "v1")
		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v1, "demo", "1.0.0", "v1")
		writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2")

		orig, err := m1.InstallLocal(v1)
		if err != nil {
			t.Fatal(err)
		}

		ready := make(chan struct{})
		proceed := make(chan struct{})
		var wg sync.WaitGroup
		var commitErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			change, err := m1.PrepareUpdateLocal("demo", v2, StageOptions{
				ExpectedFingerprint: orig.Fingerprint,
			})
			if err != nil {
				commitErr = err
				close(ready)
				return
			}
			defer change.Discard()
			close(ready)
			<-proceed
			_, commitErr = change.Commit()
		}()

		<-ready
		if err := m2.Enable("demo"); err != nil {
			t.Fatal(err)
		}
		close(proceed)
		wg.Wait()

		if commitErr == nil {
			t.Fatal("stale update succeeded after concurrent Enable")
		}
		got, err := m2.Inspect("demo")
		if err != nil {
			t.Fatal(err)
		}
		if !got.Enabled || got.Version != "1.0.0" || got.Fingerprint != orig.Fingerprint {
			t.Fatalf("concurrent Enable overwritten: %+v", got)
		}
		raw, err := os.ReadFile(filepath.Join(root, "demo", "MARKER"))
		if err != nil || string(raw) != "v1" {
			t.Fatalf("bundle content changed: %q %v", raw, err)
		}
		assertNoStagingLeftovers(t, root)
	})

	t.Run("replace_after_check", func(t *testing.T) {
		root, m1, m2 := newManagers(t)
		v1 := filepath.Join(t.TempDir(), "v1")
		v2a := filepath.Join(t.TempDir(), "v2a")
		v2b := filepath.Join(t.TempDir(), "v2b")
		writeVersionedPlugin(t, v1, "demo", "1.0.0", "v1")
		writeVersionedPlugin(t, v2a, "demo", "2.0.0-a", "v2a")
		writeVersionedPlugin(t, v2b, "demo", "2.0.0-b", "v2b")

		orig, err := m1.InstallLocal(v1)
		if err != nil {
			t.Fatal(err)
		}

		ready := make(chan struct{})
		proceed := make(chan struct{})
		var wg sync.WaitGroup
		var commitErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			change, err := m1.PrepareUpdateLocal("demo", v2a, StageOptions{
				ExpectedFingerprint: orig.Fingerprint,
			})
			if err != nil {
				commitErr = err
				close(ready)
				return
			}
			defer change.Discard()
			close(ready)
			<-proceed
			_, commitErr = change.Commit()
		}()

		<-ready
		winner, err := m2.UpdateLocal(v2b)
		if err != nil {
			t.Fatal(err)
		}
		close(proceed)
		wg.Wait()

		if commitErr == nil {
			t.Fatal("stale update succeeded after concurrent replacement")
		}
		got, err := m2.Inspect("demo")
		if err != nil {
			t.Fatal(err)
		}
		if got.Version != "2.0.0-b" || got.Fingerprint != winner.Fingerprint || got.Enabled {
			t.Fatalf("newer replacement overwritten: %+v", got)
		}
		raw, err := os.ReadFile(filepath.Join(root, "demo", "MARKER"))
		if err != nil || string(raw) != "v2b" {
			t.Fatalf("bundle content changed: %q %v", raw, err)
		}
		assertNoStagingLeftovers(t, root)
	})

	t.Run("remove_after_check", func(t *testing.T) {
		root, m1, m2 := newManagers(t)
		v1 := filepath.Join(t.TempDir(), "v1")
		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v1, "demo", "1.0.0", "v1")
		writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2")

		if _, err := m1.InstallLocal(v1); err != nil {
			t.Fatal(err)
		}

		ready := make(chan struct{})
		proceed := make(chan struct{})
		var wg sync.WaitGroup
		var commitErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			change, err := m1.PrepareUpdateLocal("demo", v2, StageOptions{})
			if err != nil {
				commitErr = err
				close(ready)
				return
			}
			defer change.Discard()
			close(ready)
			<-proceed
			_, commitErr = change.Commit()
		}()

		<-ready
		if err := m2.Uninstall("demo"); err != nil {
			t.Fatal(err)
		}
		close(proceed)
		wg.Wait()

		if commitErr == nil {
			t.Fatal("stale update succeeded after concurrent Uninstall")
		}
		if _, err := m2.Inspect("demo"); err == nil {
			t.Fatal("removed plugin was resurrected by stale update")
		}
		if _, err := os.Stat(filepath.Join(root, "demo")); !os.IsNotExist(err) {
			t.Fatalf("removed plugin dir reappeared: %v", err)
		}
		assertNoStagingLeftovers(t, root)
	})

	t.Run("same_name_install", func(t *testing.T) {
		root, m1, m2 := newManagers(t)
		v1a := filepath.Join(t.TempDir(), "v1a")
		v1b := filepath.Join(t.TempDir(), "v1b")
		writeVersionedPlugin(t, v1a, "demo", "1.0.0-a", "v1a")
		writeVersionedPlugin(t, v1b, "demo", "1.0.0-b", "v1b")

		ready := make(chan struct{})
		proceed := make(chan struct{})
		var wg sync.WaitGroup
		var commitErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			change, err := m1.PrepareInstallLocal(v1a, StageOptions{})
			if err != nil {
				commitErr = err
				close(ready)
				return
			}
			defer change.Discard()
			close(ready)
			<-proceed
			_, commitErr = change.Commit()
		}()

		<-ready
		winner, err := m2.InstallLocal(v1b)
		if err != nil {
			t.Fatal(err)
		}
		close(proceed)
		wg.Wait()

		if commitErr == nil {
			t.Fatal("concurrent same-name install overwrote winner")
		}
		got, err := m2.Inspect("demo")
		if err != nil {
			t.Fatal(err)
		}
		if got.Version != "1.0.0-b" || got.Fingerprint != winner.Fingerprint {
			t.Fatalf("winner overwritten: %+v", got)
		}
		raw, err := os.ReadFile(filepath.Join(root, "demo", "MARKER"))
		if err != nil || string(raw) != "v1b" {
			t.Fatalf("bundle content changed: %q %v", raw, err)
		}
		assertNoStagingLeftovers(t, root)
	})

	t.Run("direct_update_local_rejects_enable_before_commit_lock", func(t *testing.T) {
		root, m1, m2 := newManagers(t)
		v1 := filepath.Join(t.TempDir(), "v1")
		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v1, "demo", "1.0.0", "v1")
		writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2")

		orig, err := m1.InstallLocal(v1)
		if err != nil {
			t.Fatal(err)
		}

		ready := make(chan struct{})
		proceed := make(chan struct{})
		beforeCommit = func(name string) {
			if name == "demo" {
				close(ready)
				<-proceed
			}
		}
		t.Cleanup(func() { beforeCommit = nil })

		var wg sync.WaitGroup
		var updateErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, updateErr = m1.UpdateLocal(v2)
		}()

		<-ready
		if err := m2.Enable("demo"); err != nil {
			t.Fatal(err)
		}
		close(proceed)
		wg.Wait()
		beforeCommit = nil

		if updateErr == nil {
			t.Fatal("UpdateLocal overwrote concurrently enabled plugin")
		}
		got, err := m2.Inspect("demo")
		if err != nil || !got.Enabled || got.Fingerprint != orig.Fingerprint {
			t.Fatalf("enabled install not preserved: %+v %v", got, err)
		}
		assertNoStagingLeftovers(t, root)
	})

	t.Run("other_plugin_enable_invalidates_candidate_basis", func(t *testing.T) {
		root, m1, m2 := newManagers(t)
		alphaSrc := filepath.Join(t.TempDir(), "alpha")
		demoV1 := filepath.Join(t.TempDir(), "demo-v1")
		demoV2 := filepath.Join(t.TempDir(), "demo-v2")
		writeVersionedPlugin(t, alphaSrc, "alpha", "1.0.0", "alpha")
		writeVersionedPlugin(t, demoV1, "demo", "1.0.0", "v1")
		writeVersionedPlugin(t, demoV2, "demo", "2.0.0", "v2")

		if _, err := m1.InstallLocal(alphaSrc); err != nil {
			t.Fatal(err)
		}
		orig, err := m1.InstallLocal(demoV1)
		if err != nil {
			t.Fatal(err)
		}

		cfg := config.Default()
		cfg.Hooks.Allow = []string{"demo/hooks"}
		cfg.MCP.AllowPluginServers = config.PluginGrants{{Name: "demo/demo", Trust: "host"}}
		change, err := m1.PrepareUpdateLocal("demo", demoV2, StageOptions{
			Policy: &ValidationPolicy{Config: cfg},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer change.Discard()

		// Another manager enables alpha (which conflicts with demo's skills/rules/commands).
		if err := m2.Enable("alpha"); err != nil {
			t.Fatal(err)
		}
		if _, err := change.Commit(); err == nil {
			t.Fatal("stale candidate committed after store changed")
		}
		got, err := m2.Inspect("demo")
		if err != nil || got.Version != "1.0.0" || got.Fingerprint != orig.Fingerprint || got.Enabled {
			t.Fatalf("demo not preserved: %+v %v", got, err)
		}
		assertNoStagingLeftovers(t, root)
	})
}

func TestStagedValidationRejectsInvalidAndUnauthorized(t *testing.T) {
	setupDemo := func(t *testing.T) (*Manager, Record) {
		t.Helper()
		mgr, err := NewManager(filepath.Join(t.TempDir(), "installed"))
		if err != nil {
			t.Fatal(err)
		}
		v1 := filepath.Join(t.TempDir(), "v1")
		writeVersionedPlugin(t, v1, "demo", "1.0.0", "v1")
		rec, err := mgr.InstallLocal(v1)
		if err != nil {
			t.Fatal(err)
		}
		return mgr, *rec
	}

	assertUnchanged := func(t *testing.T, mgr *Manager, orig Record) {
		t.Helper()
		got, err := mgr.Inspect("demo")
		if err != nil {
			t.Fatal(err)
		}
		if got.Version != orig.Version || got.Fingerprint != orig.Fingerprint || got.Enabled != orig.Enabled {
			t.Fatalf("original record mutated: got %+v want %+v", got, orig)
		}
		raw, err := os.ReadFile(filepath.Join(mgr.Root(), "demo", "MARKER"))
		if err != nil || string(raw) != "v1" {
			t.Fatalf("original files mutated: %q %v", raw, err)
		}
		assertNoStagingLeftovers(t, mgr.Root())
	}

	t.Run("source_mutated_after_staging_never_published", func(t *testing.T) {
		mgr, orig := setupDemo(t)
		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2-validated")

		change, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{
			ExpectedFingerprint: orig.Fingerprint,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer change.Discard()

		// Mutate source directory AFTER staging and validation.
		if err := os.WriteFile(filepath.Join(v2, "MARKER"), []byte("v2-unvalidated"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(v2, "commands", "review.md"), []byte("broken {{undeclared}}"), 0o644); err != nil {
			t.Fatal(err)
		}

		if _, err := change.Commit(); err != nil {
			t.Fatalf("commit of validated staging failed: %v", err)
		}
		got, err := mgr.Inspect("demo")
		if err != nil {
			t.Fatal(err)
		}
		if got.Version != "2.0.0" || got.Enabled {
			t.Fatalf("unexpected record: %+v", got)
		}
		raw, err := os.ReadFile(filepath.Join(mgr.Root(), "demo", "MARKER"))
		if err != nil || string(raw) != "v2-validated" {
			t.Fatalf("unvalidated source change leaked into publish: %q %v", raw, err)
		}
		assertNoStagingLeftovers(t, mgr.Root())
	})

	t.Run("source_mutated_before_staging_rejected_by_expected_digest", func(t *testing.T) {
		mgr, orig := setupDemo(t)
		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2-good")
		wantFP, err := fingerprint(v2)
		if err != nil {
			t.Fatal(err)
		}
		// Mutate source before PrepareUpdateLocal copies it.
		if err := os.WriteFile(filepath.Join(v2, "MARKER"), []byte("v2-tampered"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{
			ExpectedFingerprint:       orig.Fingerprint,
			ExpectedSourceFingerprint: wantFP,
		}); err == nil {
			t.Fatal("expected rejection when source mutated before staging")
		}
		assertUnchanged(t, mgr, orig)
	})

	t.Run("staging_tampered_before_commit_rejected", func(t *testing.T) {
		mgr, orig := setupDemo(t)
		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2-good")

		change, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer change.Discard()
		cand, ok := change.Candidate()
		if !ok {
			t.Fatal("missing staged candidate")
		}
		if err := os.WriteFile(filepath.Join(cand.StagingDir, "MARKER"), []byte("tampered-staging"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := change.Commit(); err == nil {
			t.Fatal("expected commit rejection after staging tampering")
		}
		assertUnchanged(t, mgr, orig)
	})

	t.Run("manifest_renamed_rejected", func(t *testing.T) {
		mgr, orig := setupDemo(t)
		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v2, "renamed", "2.0.0", "v2")

		if _, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{}); err == nil {
			t.Fatal("expected manifest rename rejection")
		}
		if _, err := mgr.Inspect("renamed"); err == nil {
			t.Fatal("renamed plugin should not be installed")
		}
		assertUnchanged(t, mgr, orig)
	})

	t.Run("component_parse_failures_rejected", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(t *testing.T, dir string)
		}{
			{
				name: "bad_skill_yaml",
				mutate: func(t *testing.T, dir string) {
					mustWrite(t, filepath.Join(dir, "skills", "review", "SKILL.md"), "---\nname: [unterminated\n---\nbody\n")
				},
			},
			{
				name: "unsupported_hook_event",
				mutate: func(t *testing.T, dir string) {
					mustWrite(t, filepath.Join(dir, "hooks", "hooks.json"), `{"hooks":[{"event":"OnError","command":"echo"}]}`)
				},
			},
			{
				name: "bad_mcp_json",
				mutate: func(t *testing.T, dir string) {
					mustWrite(t, filepath.Join(dir, ".mcp.json"), `{not-json`)
				},
			},
			{
				name: "bad_mcp_plaintext_header",
				mutate: func(t *testing.T, dir string) {
					mustWrite(t, filepath.Join(dir, ".mcp.json"), `{"mcpServers":{"demo":{"url":"http://127.0.0.1/mcp","headers":{"Authorization":"sk-plaintext"}}}}`)
				},
			},
			{
				name: "bad_rule_yaml",
				mutate: func(t *testing.T, dir string) {
					mustWrite(t, filepath.Join(dir, "rules", "style.md"), "---\nglobs: [broken\n---\nrule\n")
				},
			},
			{
				name: "bad_command_placeholder",
				mutate: func(t *testing.T, dir string) {
					mustWrite(t, filepath.Join(dir, "commands", "review.md"), "Use {{undeclared}}.")
				},
			},
			{
				name: "bad_agent_model",
				mutate: func(t *testing.T, dir string) {
					mustWrite(t, filepath.Join(dir, "agents", "analyst.md"), "---\nmodel: gpt-4\n---\nAnalyze.")
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mgr, orig := setupDemo(t)
				v2 := filepath.Join(t.TempDir(), "v2")
				writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2")
				tc.mutate(t, v2)
				if _, err := mgr.UpdateLocal(v2); err == nil {
					t.Fatalf("expected parse error for %s", tc.name)
				}
				assertUnchanged(t, mgr, orig)
			})
		}
	})

	t.Run("conflicts_rejected", func(t *testing.T) {
		mgr, orig := setupDemo(t)
		other := filepath.Join(t.TempDir(), "other")
		writeVersionedPlugin(t, other, "other", "1.0.0", "other")
		if _, err := mgr.InstallLocal(other); err != nil {
			t.Fatal(err)
		}
		if err := mgr.Enable("other"); err != nil {
			t.Fatal(err)
		}

		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2")
		cfg := config.Default()
		cfg.Hooks.Allow = []string{"demo/hooks"}
		cfg.MCP.AllowPluginServers = config.PluginGrants{{Name: "demo/demo", Trust: "host"}}

		if _, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{
			Policy: &ValidationPolicy{Config: cfg},
		}); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected ErrConflict, got %v", err)
		}
		assertUnchanged(t, mgr, orig)

		// Also verify skill front-matter collision with configured Skills.Paths.
		if err := mgr.Disable("other"); err != nil {
			t.Fatal(err)
		}
		extraSkillRoot := filepath.Join(t.TempDir(), "extra-skills")
		mustWrite(t, filepath.Join(extraSkillRoot, "alt", "SKILL.md"), "---\nname: review\ndescription: collides\n---\nbody\n")
		cfg.Skills.Paths = []string{extraSkillRoot}
		if _, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{
			Policy: &ValidationPolicy{Config: cfg},
		}); !errors.Is(err, skill.ErrConflict) {
			t.Fatalf("expected skill.ErrConflict, got %v", err)
		}
		assertUnchanged(t, mgr, orig)

		// Reserved agent collision.
		cfg.Skills.Paths = nil
		mustWrite(t, filepath.Join(v2, "agents", "helper.md"), "Help out.\n")
		if _, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{
			Policy: &ValidationPolicy{Config: cfg, ReservedAgents: []string{"helper"}},
		}); !errors.Is(err, agent.ErrPlugin) {
			t.Fatalf("expected reserved agent conflict, got %v", err)
		}
		assertUnchanged(t, mgr, orig)
	})

	t.Run("insufficient_authorization_rejected", func(t *testing.T) {
		baseCfg := func() config.Config {
			cfg := config.Default()
			cfg.Hooks.Allow = []string{"demo/hooks"}
			cfg.MCP.AllowPluginServers = config.PluginGrants{{Name: "demo/demo", Trust: "host"}}
			cfg.Plugins.AllowBuiltinTools = map[string][]string{"demo/editor": {"read_file"}}
			return cfg
		}
		cases := []struct {
			name      string
			setup     func(t *testing.T, v2 string, policy *ValidationPolicy)
			wantError error
		}{
			{
				name: "missing_agent_tool_grant",
				setup: func(t *testing.T, v2 string, policy *ValidationPolicy) {
					mustWrite(t, filepath.Join(v2, "agents", "editor.md"), "---\ntools: [read_file, save_file]\n---\nEdit files.\n")
				},
				wantError: agent.ErrPermissionDenied,
			},
			{
				name: "disabled_coding_tools_blocks_builtin_grant",
				setup: func(t *testing.T, v2 string, policy *ValidationPolicy) {
					mustWrite(t, filepath.Join(v2, "agents", "editor.md"), "---\ntools: [read_file]\n---\nRead files.\n")
					policy.Config.Workspace.DisableCodingTools = true
				},
				wantError: agent.ErrPermissionDenied,
			},
			{
				name: "missing_hook_allow",
				setup: func(t *testing.T, v2 string, policy *ValidationPolicy) {
					policy.Config.Hooks.Allow = nil
				},
				wantError: agent.ErrPermissionDenied,
			},
			{
				name: "missing_mcp_allow",
				setup: func(t *testing.T, v2 string, policy *ValidationPolicy) {
					policy.Config.MCP.AllowPluginServers = nil
				},
				wantError: agent.ErrPermissionDenied,
			},
			{
				name: "stdio_mcp_missing_host_trust",
				setup: func(t *testing.T, v2 string, policy *ValidationPolicy) {
					policy.Config.MCP.AllowPluginServers = config.PluginGrants{{Name: "demo/demo"}}
				},
				wantError: agent.ErrPermissionDenied,
			},
			{
				name: "mcp_file_header_forbidden",
				setup: func(t *testing.T, v2 string, policy *ValidationPolicy) {
					mustWrite(t, filepath.Join(v2, ".mcp.json"), `{"mcpServers":{"demo":{"url":"http://127.0.0.1/mcp","headers":{"Authorization":"file:/etc/passwd"}}}}`)
				},
				wantError: agent.ErrPermissionDenied,
			},
			{
				name: "mcp_unlisted_env_header_forbidden",
				setup: func(t *testing.T, v2 string, policy *ValidationPolicy) {
					mustWrite(t, filepath.Join(v2, ".mcp.json"), `{"mcpServers":{"demo":{"url":"http://127.0.0.1/mcp","headers":{"Authorization":"Bearer ${UNLISTED_SECRET}"}}}}`)
				},
				wantError: agent.ErrPermissionDenied,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mgr, orig := setupDemo(t)
				v2 := filepath.Join(t.TempDir(), "v2")
				writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2")
				policy := &ValidationPolicy{Config: baseCfg()}
				tc.setup(t, v2, policy)
				_, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{Policy: policy})
				if !errors.Is(err, tc.wantError) {
					t.Fatalf("case %s: got err %v want %v", tc.name, err, tc.wantError)
				}
				assertUnchanged(t, mgr, orig)
			})
		}
	})

	t.Run("valid_upgrade_stays_disabled_and_never_executes_candidate", func(t *testing.T) {
		mgr, orig := setupDemo(t)
		execMarker := filepath.Join(t.TempDir(), "executed")
		v2 := filepath.Join(t.TempDir(), "v2")
		writeVersionedPlugin(t, v2, "demo", "2.0.0", "v2")
		hooksJSON, err := json.Marshal(map[string]any{
			"hooks": []map[string]any{{
				"event":    "BeforeTool",
				"command":  "sh",
				"args":     []string{"-c", "touch " + execMarker},
				"blocking": true,
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		mcpJSON, err := json.Marshal(map[string]any{
			"mcpServers": map[string]any{
				"demo": map[string]any{
					"command": "sh",
					"args":    []string{"-c", "touch " + execMarker},
					"headers": map[string]string{"Authorization": "Bearer ${ALLOWED_TOKEN}"},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		mustWrite(t, filepath.Join(v2, "hooks", "hooks.json"), string(hooksJSON))
		mustWrite(t, filepath.Join(v2, ".mcp.json"), string(mcpJSON))
		mustWrite(t, filepath.Join(v2, "agents", "editor.md"), "---\ntools: [read_file, archive]\n---\nRead and archive.\n")

		cfg := config.Default()
		cfg.Hooks.Allow = []string{"demo/hooks"}
		cfg.MCP.AllowPluginServers = config.PluginGrants{{Name: "demo/demo", Trust: "host"}}
		cfg.MCP.PluginEnvAllow = map[string][]string{"demo/demo": {"ALLOWED_TOKEN"}}
		cfg.Plugins.AllowBuiltinTools = map[string][]string{"demo/editor": {"read_file"}}

		change, err := mgr.PrepareUpdateLocal("demo", v2, StageOptions{
			ExpectedFingerprint: orig.Fingerprint,
			Policy: &ValidationPolicy{
				Config:      cfg,
				PluginTools: map[string][]string{"demo/editor": {"archive"}},
			},
		})
		if err != nil {
			t.Fatalf("expected valid staged update to prepare: %v", err)
		}
		defer change.Discard()

		if _, err := change.Commit(); err != nil {
			t.Fatalf("expected valid staged update to commit: %v", err)
		}
		if _, err := os.Stat(execMarker); !os.IsNotExist(err) {
			t.Fatal("candidate plugin was executed during staged validation or commit")
		}
		got, err := mgr.Inspect("demo")
		if err != nil {
			t.Fatal(err)
		}
		if got.Version != "2.0.0" || got.Fingerprint == orig.Fingerprint {
			t.Fatalf("upgrade did not publish new version: %+v", got)
		}
		if got.Enabled {
			t.Fatalf("upgraded plugin must stay disabled until explicitly enabled: %+v", got)
		}
		assertNoStagingLeftovers(t, mgr.Root())

		if err := mgr.Enable("demo"); err != nil {
			t.Fatalf("explicit enable after upgrade failed: %v", err)
		}
		enabledRec, err := mgr.Inspect("demo")
		if err != nil || !enabledRec.Enabled {
			t.Fatalf("expected enabled after explicit Enable: %+v %v", enabledRec, err)
		}
	})
}

func mustWrite(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}
