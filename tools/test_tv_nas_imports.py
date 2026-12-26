"""Check the Apple NAS authorization boundary without building the TV SDK."""
from pathlib import Path
import unittest


APPLE = Path(__file__).resolve().parents[1] / "apps/apple"


def source(path, tv):
    """Select the tvOS branches in the shared Online controllers."""
    lines = []
    active = [True]
    for line in (APPLE / path).read_text().splitlines():
        directive = line.strip()
        if directive in ("#if os(tvOS)", "#if !os(tvOS)"):
            active.append(active[-1] and (tv == ("!" not in directive)))
        elif directive == "#else":
            active[-1] = active[-2] and not active[-1]
        elif directive == "#endif":
            active.pop()
        elif active[-1]:
            lines.append(line)
    return "\n".join(lines)


class TvNasImports(unittest.TestCase):
    def test_tv_grants_only_after_explicit_token_confirmation(self):
        root = source("TV/TroveTV.swift", True)
        shelf = source("Sources/Online/MediaSourcesController.swift", True)
        panel = source("Sources/Online/MediaNasImportsController.swift", True)
        self.assertNotIn("setManagementAuthorization", root + shelf)
        self.assertIn("MediaSourcesController(library: library)", root)
        self.assertIn("browser.pairedFiles(", shelf)
        self.assertIn("MediaNasImportsController(library: library, pairingId: key)", shelf)
        self.assertIn("isSecureTextEntry = true", panel)
        steps = ["Allow Remote Management", "!token.trimmingCharacters", "open(token: token)",
                 "TroveUiApp.fromLibrary(", "remoteManagement: true", "app.onlineMedia()",
                 "browser.pairedImports(pairingId: pairingId, managementToken: token)",
                 "observe(service)", "service.request(revision:"]
        positions = [panel.index(step) for step in steps]
        self.assertEqual(positions, sorted(positions))
        self.assertEqual(panel.count("remoteManagement: true"), 1)

    def test_panel_drain_outlives_cancelled_opener_and_checks_close_result(self):
        for tv in (True, False):
            panel = source("Sources/Online/MediaNasImportsController.swift", tv)
            opener = panel.split("private func open(token:", 1)[1].split("private func observe", 1)[0]
            self.assertIn("drain(service)", opener)
            self.assertNotIn("await service.close()", opener)
            self.assertIn("try await service.close()", panel)
            drain = panel.split("private func drain(", 1)[1].split("private func authorize()", 1)[0]
            self.assertIn("Task { @MainActor [weak self]", drain)
            self.assertIn("self?.unconfirmedClose()", drain)
            self.assertEqual("(try? await app.close().clean) != true" in panel, tv)

    def test_panel_releases_tv_authority_on_exit_background_and_open_failure(self):
        panel = source("Sources/Online/MediaNasImportsController.swift", True)
        exit_paths, cleanup = panel.split("private func close()")
        self.assertIn("isMovingFromParent", exit_paths)
        self.assertIn("didEnterBackgroundNotification", exit_paths)
        self.assertEqual(exit_paths.count("close()"), 2)
        cleanup, actions = cleanup.split("private func authorize()")
        for step in ["action?.cancel()", "updates?.cancel()", "service.close()",
                     "managementApp = nil", "app.close()"]:
            self.assertIn(step, cleanup)
        failure = actions.split("} catch {", 1)[1].split("private func observe")[0]
        self.assertIn("close()", failure)
        confirmation = actions.split("Download to paired library", 1)[1]
        cancel = confirmation.split("style: .cancel", 1)[1].split("style: .default", 1)[0]
        self.assertIn("close()", cancel)
        self.assertIn("if !Task.isCancelled { self?.close() }", actions)

    def test_other_hosts_keep_the_settings_bound_browser(self):
        shelf = source("Sources/Online/MediaSourcesController.swift", False)
        panel = source("Sources/Online/MediaNasImportsController.swift", False)
        self.assertIn("MediaNasImportsController(browser: browser, pairingId: key)", shelf)
        self.assertIn("browser.pairedImports(", panel)
        self.assertNotIn("setManagementAuthorization", shelf + panel)
        self.assertNotIn("TroveUiApp.fromLibrary", shelf + panel)
