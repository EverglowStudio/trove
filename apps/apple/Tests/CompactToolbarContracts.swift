import UIKit
import XCTest
@testable import Trove

@MainActor
final class CompactToolbarContracts: XCTestCase {
    private let node = String(repeating: "long-local-node-", count: 8)

    private func connection(_ states: [SyncCommitState], phase: ConnectionPhase = .connected,
                            error: UiError? = nil) -> ConnectionSnapshot {
        var commits: [String: SyncCommitRecord] = [:]
        for (index, state) in states.enumerated() {
            let id = String(index)
            commits[id] = SyncCommitRecord(commitId: id, state: state, updatedAtMs: UInt64(index))
        }
        return ConnectionSnapshot(phase: phase, syncCommits: commits, lastError: error)
    }

    func testLocalSaveAndDistinctTargetsRemainAccessible() throws {
        let target = TargetStatusSnapshot(libraryNodeId: node, managementNodeId: node)
        let saved = connection([.localSaved(localVersion: [])])
        let status = LibraryConnectionStatus(target: target, connection: saved)
        let bar = ViewPaneToolbar()
        bar.apply(status)
        let badge = bar.connectionBadgeButton
        XCTAssertEqual(badge.text, "Local Saved")
        XCTAssertTrue(badge.accessibilityTraits.contains(.button))
        XCTAssertTrue(try XCTUnwrap(badge.accessibilityValue).contains(target.targetSummaryText))
        XCTAssertTrue(try XCTUnwrap(badge.accessibilityValue).contains("Local Saved"))
        var opens = 0
        badge.onOpen = { opens += 1 }
        badge.sendActions(for: .primaryActionTriggered)
        XCTAssertEqual(opens, 1)
        XCTAssertTrue(badge.accessibilityActivate())
        XCTAssertEqual(opens, 2)

        let footer = LibraryConnectionButton(frame: CGRect(x: 6, y: 6, width: 212, height: 32))
        let sidebar = UIView(frame: CGRect(x: 0, y: 0, width: 224, height: 48))
        sidebar.addSubview(footer)
        footer.onOpen = { opens += 1 }
        status.apply(to: footer, compact: false)
        XCTAssertEqual(footer.configuration?.title, "Local Library")
        XCTAssertEqual(footer.accessibilityValue, badge.accessibilityValue)
        status.apply(to: footer, compact: true)
        XCTAssertNil(footer.configuration?.title)
        XCTAssertEqual(footer.accessibilityValue, badge.accessibilityValue)
        XCTAssertNotNil(footer.configuration?.image)
        footer.frame.size.width = SidebarDisplayWidthMode.compactIcons.preferredWidth - 12
        let center = CGPoint(x: footer.frame.midX, y: footer.frame.midY)
        XCTAssertTrue(sidebar.hitTest(center, with: nil)?.isDescendant(of: footer) == true)
        footer.sendActions(for: .primaryActionTriggered)
        XCTAssertEqual(opens, 3)
        XCTAssertTrue(footer.accessibilityActivate())
        XCTAssertEqual(opens, 4)

        let split = TargetStatusSnapshot(libraryNodeId: node, remoteSyncConfigured: true,
                                         remoteSyncNodeId: "nas-main", managementNodeId: "exec-nas")
        let confirmed = connection([.remoteConfirmed(localVersion: [], confirmedWatermark: "1")])
        let distinct = LibraryConnectionStatus(target: split, connection: confirmed)
        bar.apply(distinct)
        distinct.apply(to: footer, compact: false)
        XCTAssertTrue(try XCTUnwrap(badge.text).contains("exec-nas"))
        XCTAssertTrue(try XCTUnwrap(badge.text).contains("Remote Confirmed"))
        XCTAssertTrue(try XCTUnwrap(footer.accessibilityValue).contains("nas-main"))
    }

    func testSimultaneousWarningsSurviveConnectionChanges() {
        let target = TargetStatusSnapshot(readOnlyCeiling: true)
        let states: [SyncCommitState] = [
            .conflict(localVersion: [], remoteVersion: nil, reason: "Changed"),
            .pendingSync(localVersion: []), .pendingSync(localVersion: []),
        ]
        let offline = connection(states, phase: .offline, error: UiError(code: .unavailable, message: "Try again"))
        let status = LibraryConnectionStatus(target: target, connection: offline)
        for warning in ["Sync Conflict", "Offline", "Pending Sync (2)", "Read-Only", "Connection Error"] {
            XCTAssertTrue(status.badge.contains(warning), warning)
            XCTAssertTrue(status.details.contains(warning), warning)
        }
        XCTAssertTrue(status.details.contains("Try again"))
        XCTAssertEqual(status.tint, .systemRed)
        let denied = LibraryConnectionStatus(target: target, connection: connection([], phase: .unauthorized))
        XCTAssertTrue(denied.badge.contains("Unauthorized"))
        XCTAssertEqual(denied.tint, .systemRed)
        let restricted = LibraryConnectionStatus(target: nil, connection: connection([]), viewReadOnly: true)
        XCTAssertTrue(restricted.badge.contains("Read-Only"))
        XCTAssertTrue(restricted.details.contains("Read-Only"))
    }

    func testLayoutActionsAndWriteCeiling() {
        let bar = ViewPaneToolbar()
        var selected: [ViewLayout] = []
        bar.onSwitchLayout = { selected.append($0) }
        for (index, layout) in [ViewLayout.list, .gallery, .column].enumerated() {
            bar.layoutSegmented.selectedSegmentIndex = index
            bar.layoutSegmented.sendActions(for: .valueChanged)
            bar.apply(ViewSnapshot(sessionId: "toolbar", viewId: "test", title: "视图", layout: layout))
            XCTAssertEqual(bar.layoutCompactButton.accessibilityValue, bar.layoutSegmented.titleForSegment(at: index))
        }
        XCTAssertEqual(selected, [.list, .gallery, .column])
        bar.apply(ViewSnapshot(
            sessionId: "toolbar", viewId: "similar", title: "Similar", sourceKind: .similar,
            capabilities: ViewCapabilities(supportedLayouts: [.list, .gallery])
        ))
        XCTAssertFalse(bar.layoutSegmented.isEnabledForSegment(at: 2))
        XCTAssertTrue((bar.layoutCompactButton.menu?.children.last as? UIAction)?.attributes.contains(.disabled) == true)
        bar.apply(ViewSnapshot(sessionId: "toolbar", viewId: "native", title: "Native", sourceKind: .directory))
        XCTAssertTrue(bar.layoutSegmented.isEnabledForSegment(at: 2))
        for readOnly in [true, false] {
            bar.setReadOnly(readOnly)
            XCTAssertEqual(bar.saveAsButton.isEnabled, !readOnly)
            XCTAssertEqual(bar.rerandomizeButton.isEnabled, !readOnly)
        }
    }

    func testChineseTitleAndHitTargetsAcrossResizes() throws {
        let host = UIView(frame: CGRect(x: 0, y: 0, width: 688, height: 684))
        let bar = ViewPaneToolbar()
        bar.translatesAutoresizingMaskIntoConstraints = false
        host.addSubview(bar)
        NSLayoutConstraint.activate([
            bar.topAnchor.constraint(equalTo: host.topAnchor),
            bar.leadingAnchor.constraint(equalTo: host.leadingAnchor),
            bar.trailingAnchor.constraint(equalTo: host.trailingAnchor),
        ])
        bar.apply(LibraryConnectionStatus(target: TargetStatusSnapshot(libraryNodeId: node, managementNodeId: node),
                                          connection: connection([.localSaved(localVersion: [])])))

        // 912 pt window minus the expanded sidebar, the split-pane minimum, then back to wide.
        for width: CGFloat in [912 - SidebarDisplayWidthMode.expanded.preferredWidth, 300, 460, 1024] {
            host.frame.size.width = width
            bar.collapsed = width < 460
            for mode in ["idle", "editing", "query", "idle"] {
                let query = mode == "idle" ? "" : String(repeating: "中文查询", count: 20)
                bar.apply(ViewSnapshot(
                    sessionId: "toolbar", viewId: "test", title: "日用中文视图",
                    capabilities: ViewCapabilities(canRerandomize: mode != "idle"),
                    refreshNotice: mode == "idle" ? nil : .seedUpdated(scope: ["test"]),
                    search: SearchUiState(isActive: mode != "idle", inputExpanded: mode == "editing", queryText: query)
                ))
                host.layoutIfNeeded()
                host.layoutIfNeeded() // Apply any intrinsic height change from wrapping.

                let key = "\(Int(width)) \(mode)"
                XCTAssertEqual(bar.bounds.height, bar.intrinsicContentSize.height, key)
                XCTAssertGreaterThanOrEqual(bar.titleLabel.bounds.width, bar.titleLabel.intrinsicContentSize.width, key)
                XCTAssertFalse(bar.titleLabel.isHidden, key)
                XCTAssertEqual(bar.titleLabel.text, "日用中文视图", key)
                XCTAssertEqual(bar.searchField.text, query, key)
                XCTAssertEqual(bar.searchToggleButton.isHidden, mode != "idle", key)
                XCTAssertEqual(bar.searchField.isHidden, mode != "editing", key)
                XCTAssertEqual(bar.searchActivePillButton.isHidden, mode != "query", key)
                XCTAssertFalse(bar.connectionBadgeButton.isHidden, key)
                XCTAssertNotEqual(bar.layoutSegmented.isHidden, bar.layoutCompactButton.isHidden, key)
                if width >= 688 && mode == "idle" {
                    XCTAssertEqual(bar.bounds.height, ViewPaneToolbar.rowHeight, key)
                    XCTAssertGreaterThanOrEqual(bar.bounds.height, 40, key)
                    XCTAssertLessThanOrEqual(bar.bounds.height, 44, key)
                    XCTAssertFalse(bar.layoutSegmented.isHidden, key)
                }
                let hairline = try XCTUnwrap(bar.subviews.first { $0.accessibilityIdentifier == "trove.view.toolbar.hairline" }, key)
                XCTAssertFalse(hairline.isHidden, key)
                XCTAssertEqual(hairline.frame.maxY, bar.bounds.maxY, accuracy: 0.5, key)
                XCTAssertGreaterThan(hairline.frame.height, 0, key)
                XCTAssertLessThanOrEqual(hairline.frame.height, 1.0, key)

                let capsule = try XCTUnwrap(bar.subviews.first { $0.accessibilityIdentifier == "trove.view.search-capsule" }, key)
                var controls: [UIView] = [bar.editViewButton, bar.saveAsButton, bar.inspectorToggleButton,
                                          bar.connectionBadgeButton]
                if bar.layoutSegmented.isHidden {
                    let menu = try XCTUnwrap(bar.layoutCompactButton.menu)
                    XCTAssertEqual(menu.children.map(\.title), ["List", "Gallery", "Column"])
                    XCTAssertTrue(bar.layoutCompactButton.showsMenuAsPrimaryAction)
                    controls.append(bar.layoutCompactButton)
                } else {
                    XCTAssertEqual(bar.layoutSegmented.numberOfSegments, 3)
                    XCTAssertGreaterThanOrEqual(bar.layoutSegmented.bounds.width, bar.layoutSegmented.intrinsicContentSize.width)
                    controls.append(bar.layoutSegmented)
                }
                if mode == "idle" {
                    XCTAssertTrue(capsule.isHidden, key)
                    controls.append(bar.searchToggleButton)
                } else {
                    let input: UIView = mode == "editing" ? bar.searchField : bar.searchActivePillButton
                    XCTAssertGreaterThanOrEqual(input.bounds.width, 140, key)
                    XCTAssertFalse(capsule.isHidden, key)
                    XCTAssertEqual(capsule.frame, input.frame.union(bar.searchExitButton.frame), key)
                    XCTAssertGreaterThanOrEqual(capsule.layer.cornerRadius, 12, key)
                    controls += [input, bar.searchExitButton, bar.rerandomizeButton, bar.refreshPillButton]
                }

                var frames = [bar.titleLabel.frame]
                for control in controls {
                    let label = "\(key) \(control.accessibilityIdentifier ?? "?")"
                    XCTAssertTrue(bar.bounds.contains(control.frame), label)
                    XCTAssertFalse(frames.contains { $0.intersects(control.frame) }, label)
                    XCTAssertGreaterThanOrEqual(control.bounds.width, 32, label)
                    XCTAssertGreaterThanOrEqual(control.bounds.height, 28, label)
                    let center = CGPoint(x: control.frame.midX, y: control.frame.midY)
                    XCTAssertTrue(host.hitTest(center, with: nil)?.isDescendant(of: control) == true, label)
                    frames.append(control.frame)
                }
                print("CompactToolbar \(key) height=\(bar.bounds.height) frames=\(frames)")
            }
        }
    }
}
