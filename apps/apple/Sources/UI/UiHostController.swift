import Combine
import CoreGraphics
import CryptoKit
import Darwin
import Foundation
import Security
import TroveFfiApple
import UIKit

/// FIFO non-barging async mutex for operations that suspend on the main actor.
@MainActor
private final class MainActorAsyncLock {
    private var isLocked = false
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func withLock<T>(_ operation: () async throws -> T) async rethrows -> T {
        if isLocked {
            await withCheckedContinuation { cont in
                waiters.append(cont)
            }
        }
        isLocked = true
        defer {
            if !waiters.isEmpty {
                let next = waiters.removeFirst()
                next.resume()
            } else {
                isLocked = false
            }
        }
        return try await operation()
    }
}

/// Pluggable secret storage used for sensitive credentials (e.g. remote management tokens).
/// Production uses Apple Keychain (`KeychainSecretStore`); tests inject `InMemorySecretStore`
/// so secrets are NEVER written to `UserDefaults` and tests never touch the user's real Keychain (P0-1).
protocol TroveSecretStore: Sendable {
    func loadSecret(account: String) -> String?
    @discardableResult
    func saveSecret(_ value: String, account: String) -> Bool
    func deleteSecret(account: String)
}

/// Production Apple Keychain-backed secret store (`Security.framework`).
final class KeychainSecretStore: TroveSecretStore, Sendable {
    static let shared = KeychainSecretStore(service: "studio.everglow.trove.credentials")

    let service: String

    init(service: String = "studio.everglow.trove.credentials") {
        self.service = service
    }

    func loadSecret(account: String) -> String? {
        let query: [CFString: Any] = [
            kSecClass: kSecClassGenericPassword,
            kSecAttrService: service,
            kSecAttrAccount: account,
            kSecReturnData: true,
            kSecMatchLimit: kSecMatchLimitOne,
        ]
        var result: CFTypeRef?
        let status = SecItemCopyMatching(query as CFDictionary, &result)
        guard status == errSecSuccess,
              let data = result as? Data,
              let text = String(data: data, encoding: .utf8),
              !text.isEmpty
        else {
            return nil
        }
        return text
    }

    @discardableResult
    func saveSecret(_ value: String, account: String) -> Bool {
        let trimmed = value.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty, let data = trimmed.data(using: .utf8) else {
            deleteSecret(account: account)
            return true
        }
        let baseQuery: [CFString: Any] = [
            kSecClass: kSecClassGenericPassword,
            kSecAttrService: service,
            kSecAttrAccount: account,
        ]
        let attributes: [CFString: Any] = [
            kSecValueData: data,
            kSecAttrAccessible: kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly,
        ]
        let updateStatus = SecItemUpdate(baseQuery as CFDictionary, attributes as CFDictionary)
        if updateStatus == errSecSuccess {
            return true
        }
        if updateStatus == errSecItemNotFound {
            var addQuery = baseQuery
            addQuery[kSecValueData] = data
            addQuery[kSecAttrAccessible] = kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
            return SecItemAdd(addQuery as CFDictionary, nil) == errSecSuccess
        }
        return false
    }

    func deleteSecret(account: String) {
        let query: [CFString: Any] = [
            kSecClass: kSecClassGenericPassword,
            kSecAttrService: service,
            kSecAttrAccount: account,
        ]
        SecItemDelete(query as CFDictionary)
    }
}

/// Thread-safe in-memory secret store for deterministic unit/XCTest isolation without touching Keychain.
final class InMemorySecretStore: TroveSecretStore, @unchecked Sendable {
    private let lock = NSLock()
    private var storage: [String: String] = [:]

    init(initial: [String: String] = [:]) {
        self.storage = initial
    }

    func loadSecret(account: String) -> String? {
        lock.lock()
        defer { lock.unlock() }
        return storage[account]
    }

    @discardableResult
    func saveSecret(_ value: String, account: String) -> Bool {
        let trimmed = value.trimmingCharacters(in: .whitespacesAndNewlines)
        lock.lock()
        defer { lock.unlock() }
        if trimmed.isEmpty {
            storage.removeValue(forKey: account)
        } else {
            storage[account] = trimmed
        }
        return true
    }

    func deleteSecret(account: String) {
        lock.lock()
        defer { lock.unlock() }
        storage.removeValue(forKey: account)
    }
}

/// Persisted target & execution-node profile allowing independent configuration of:
/// 1) Local synced library / media target
/// 2) Optional paired remote sync peer (disconnectable without blocking local browsing/rating)
/// 3) Independent management execution node & authorization
///
/// SECURITY (P0-1): Contains ZERO secret tokens! Management tokens are stored exclusively
/// in `TroveSecretStore` (Apple Keychain) and are NEVER serialized to `UserDefaults`.
struct TroveTargetProfile: Sendable, Codable, Equatable {
    static let defaultsKey = "trove.targetProfile.v1"

    var workspaceId: String
    var libraryRoot: String?
    var platformSock: String?
    var pairingId: String?
    var remoteSyncNodeId: String?
    var remoteSyncPlatformSock: String?
    var remoteSyncPairingId: String?
    var managementNodeId: String?
    var managementSock: String?
    var managementPairingId: String?
    var localManagementAuthorized: Bool
    var remoteManagementAuthorized: Bool
    var readOnlyCeiling: Bool

    init(
        workspaceId: String = "default",
        libraryRoot: String? = nil,
        platformSock: String? = nil,
        pairingId: String? = nil,
        remoteSyncNodeId: String? = nil,
        remoteSyncPlatformSock: String? = nil,
        remoteSyncPairingId: String? = nil,
        managementNodeId: String? = nil,
        managementSock: String? = nil,
        managementPairingId: String? = nil,
        localManagementAuthorized: Bool = false,
        remoteManagementAuthorized: Bool = false,
        readOnlyCeiling: Bool = false
    ) {
        self.workspaceId = workspaceId
        self.libraryRoot = libraryRoot
        self.platformSock = platformSock
        self.pairingId = pairingId
        self.remoteSyncNodeId = remoteSyncNodeId
        self.remoteSyncPlatformSock = remoteSyncPlatformSock
        self.remoteSyncPairingId = remoteSyncPairingId
        self.managementNodeId = managementNodeId
        self.managementSock = managementSock
        self.managementPairingId = managementPairingId
        self.localManagementAuthorized = localManagementAuthorized
        self.remoteManagementAuthorized = remoteManagementAuthorized
        self.readOnlyCeiling = readOnlyCeiling
    }

    static func managementTokenAccount(workspaceId: String) -> String {
        "management-token.\(workspaceId)"
    }

    static func loadManagementToken(
        workspaceId: String,
        secretStore: any TroveSecretStore = KeychainSecretStore.shared
    ) -> String? {
        secretStore.loadSecret(account: managementTokenAccount(workspaceId: workspaceId))
    }

    @discardableResult
    static func saveManagementToken(
        _ token: String,
        workspaceId: String,
        secretStore: any TroveSecretStore = KeychainSecretStore.shared
    ) -> Bool {
        secretStore.saveSecret(token, account: managementTokenAccount(workspaceId: workspaceId))
    }

    static func deleteManagementToken(
        workspaceId: String,
        secretStore: any TroveSecretStore = KeychainSecretStore.shared
    ) {
        secretStore.deleteSecret(account: managementTokenAccount(workspaceId: workspaceId))
    }

    static func load(defaults: UserDefaults = .standard) -> TroveTargetProfile? {
        guard let json = defaults.string(forKey: defaultsKey) else { return nil }
        guard let decoded = try? UiJson.decode(TroveTargetProfile.self, from: json) else { return nil }
        // Scrub any legacy plaintext managementToken field that may have existed in UserDefaults.
        if json.contains("managementToken") || json.contains("management_token") {
            decoded.save(defaults: defaults)
        }
        return decoded
    }

    func save(defaults: UserDefaults = .standard) {
        if let json = try? UiJson.encode(self) {
            defaults.set(json, forKey: Self.defaultsKey)
        }
    }

    static func clear(defaults: UserDefaults = .standard) {
        defaults.removeObject(forKey: defaultsKey)
    }
}

/// Result of closing an auxiliary `TroveLibrary` handle (remote sync or paired management).
struct AuxiliaryLibraryCloseOutcome: Sendable, Equatable {
    let firstError: String?
    let cleanupErrors: [String]
}

/// Abstract closeable library handle so `UiHostController` collects & reports real close reports
/// from `remoteSyncLibrary` and `managementPairedLibrary` (and XCTests can verify error propagation, P1-10).
protocol CloseableLibraryHandle: AnyObject, Sendable {
    func closeAuxiliaryLibrary() async throws -> AuxiliaryLibraryCloseOutcome
}

extension TroveLibrary: CloseableLibraryHandle {
    func closeAuxiliaryLibrary() async throws -> AuxiliaryLibraryCloseOutcome {
        let report = try await close()
        return AuxiliaryLibraryCloseOutcome(
            firstError: report.firstError.map { "\($0)" },
            cleanupErrors: report.cleanupErrors.map { "\($0)" }
        )
    }
}

/// How local/daemon startup bootstraps the workspace library (P1-1).
enum LocalLibraryBootstrapMode: Sendable, Equatable {
    case connectDaemon(platformSock: String)
    case openExisting(root: String)
    case initializeLocal(root: String)
}

/// Connection role isolating `weft-file-cache` exclusive disk locks under `mediaCacheRoot` (E01).
enum TroveMediaCacheRole: Sendable, Equatable, Hashable {
    case primary
    case pairedManagement(identifier: String)
    case remoteSync(identifier: String)
}

/// Launch configuration parsed from process arguments and persisted local synced library profile.
struct TroveLaunchConfiguration: Sendable, Equatable {
    let platformSock: String?
    let managementSock: String?
    let managementToken: String?
    let managementNodeId: String?
    let managementPairingId: String?
    let remoteSyncNodeId: String?
    let remoteSyncPlatformSock: String?
    let remoteSyncPairingId: String?
    let workspaceId: String
    let fileGrantToken: String?
    let mediaCacheRoot: String
    let libraryRoot: String?
    let pairingId: String?
    let fixturePath: String?
    let storeDir: String
    let nodeId: String
    let readOnlyCeiling: Bool
    let localManagementAuthorized: Bool?
    let remoteManagementAuthorized: Bool?
    let autoCreateDefaultLocalLibrary: Bool
    let hasExplicitTarget: Bool

    init(
        platformSock: String? = nil,
        managementSock: String? = nil,
        managementToken: String? = nil,
        managementNodeId: String? = nil,
        managementPairingId: String? = nil,
        remoteSyncNodeId: String? = nil,
        remoteSyncPlatformSock: String? = nil,
        remoteSyncPairingId: String? = nil,
        workspaceId: String = "default",
        fileGrantToken: String? = nil,
        mediaCacheRoot: String = FileManager.default.temporaryDirectory.appendingPathComponent("TroveMediaCache").path,
        libraryRoot: String? = nil,
        pairingId: String? = nil,
        fixturePath: String? = nil,
        storeDir: String = FileManager.default.temporaryDirectory.appendingPathComponent("Trove").path,
        nodeId: String = "apple-local",
        readOnlyCeiling: Bool = false,
        localManagementAuthorized: Bool? = nil,
        remoteManagementAuthorized: Bool? = nil,
        autoCreateDefaultLocalLibrary: Bool = false,
        hasExplicitTarget: Bool = false
    ) {
        self.platformSock = platformSock
        self.managementSock = managementSock
        self.managementToken = managementToken
        self.managementNodeId = managementNodeId
        self.managementPairingId = managementPairingId
        self.remoteSyncNodeId = remoteSyncNodeId
        self.remoteSyncPlatformSock = remoteSyncPlatformSock
        self.remoteSyncPairingId = remoteSyncPairingId
        self.workspaceId = workspaceId
        self.fileGrantToken = fileGrantToken
        self.mediaCacheRoot = mediaCacheRoot
        self.libraryRoot = libraryRoot
        self.pairingId = pairingId
        self.fixturePath = fixturePath
        self.storeDir = storeDir
        self.nodeId = nodeId
        self.readOnlyCeiling = readOnlyCeiling
        self.localManagementAuthorized = localManagementAuthorized
        self.remoteManagementAuthorized = remoteManagementAuthorized
        self.autoCreateDefaultLocalLibrary = autoCreateDefaultLocalLibrary
        self.hasExplicitTarget = hasExplicitTarget
    }

    static func defaultAppSupportDirectory() -> URL {
        FileManager.default
            .urls(for: .applicationSupportDirectory, in: .userDomainMask)
            .first?
            .appendingPathComponent("Trove", isDirectory: true)
            ?? FileManager.default.temporaryDirectory.appendingPathComponent("Trove", isDirectory: true)
    }

    static func defaultLocalLibraryRoot(storeDir: String? = nil) -> String {
        let base = storeDir.map { URL(fileURLWithPath: $0, isDirectory: true) } ?? defaultAppSupportDirectory()
        return base.appendingPathComponent("library", isDirectory: true).path
    }

    static func fromProcessArguments(
        _ arguments: [String] = ProcessInfo.processInfo.arguments,
        savedProfile saved: TroveTargetProfile? = TroveTargetProfile.load(),
        secretStore: any TroveSecretStore = KeychainSecretStore.shared
    ) -> TroveLaunchConfiguration {
        func value(after flag: String) -> String? {
            if let inline = arguments.first(where: { $0.hasPrefix(flag + "=") }) {
                return String(inline.dropFirst(flag.count + 1))
            }
            guard let index = arguments.firstIndex(of: flag), index + 1 < arguments.count else {
                return nil
            }
            return arguments[index + 1]
        }

        let appSupport = defaultAppSupportDirectory()
        let caches = FileManager.default
            .urls(for: .cachesDirectory, in: .userDomainMask)
            .first?
            .appendingPathComponent("TroveMediaCache", isDirectory: true)
            ?? FileManager.default.temporaryDirectory.appendingPathComponent("TroveMediaCache", isDirectory: true)

        let explicitPlatformSock = value(after: "-trove-platform-sock")
        let explicitLibraryRoot = value(after: "-trove-library-root")
        // Keep explicit launches out of the saved workspace, including its command ledger.
        let target = explicitLibraryRoot ?? explicitPlatformSock
        // A new target inherits the read-only ceiling, never management grants.
        let savedProfile = target == nil ? saved : TroveTargetProfile(readOnlyCeiling: saved?.readOnlyCeiling ?? false)
        let defaultStore = target.map { appSupport.appendingPathComponent("targets/\(fnv1a64Hex($0))") } ?? appSupport
        let storeDir = value(after: "-trove-store-dir") ?? defaultStore.path
        let profilePlatformSock = savedProfile?.platformSock
        let profileLibraryRoot = savedProfile?.libraryRoot

        let resolvedPlatformSock = explicitPlatformSock ?? profilePlatformSock
        // Regular launch without arguments restores the local synced library workspace (never a standalone-only landing)!
        let resolvedLibraryRoot: String?
        let autoCreateLocal: Bool
        if let explicit = explicitLibraryRoot {
            resolvedLibraryRoot = explicit
            autoCreateLocal = false
        } else if let savedRoot = profileLibraryRoot {
            resolvedLibraryRoot = savedRoot
            autoCreateLocal = true
        } else if resolvedPlatformSock == nil {
            resolvedLibraryRoot = defaultLocalLibraryRoot(storeDir: storeDir)
            autoCreateLocal = true
        } else {
            resolvedLibraryRoot = nil
            autoCreateLocal = false
        }

        let explicitReadOnly = arguments.contains("-trove-read-only")
        let resolvedWorkspaceId = value(after: "-trove-workspace") ?? savedProfile?.workspaceId ?? "default"
        var resolvedMgmtToken = value(after: "-trove-management-token")
        if target == nil, resolvedMgmtToken == nil {
            resolvedMgmtToken = TroveTargetProfile.loadManagementToken(
                workspaceId: resolvedWorkspaceId, secretStore: secretStore
            )
        }

        return TroveLaunchConfiguration(
            platformSock: resolvedPlatformSock,
            managementSock: value(after: "-trove-management-sock") ?? savedProfile?.managementSock,
            managementToken: resolvedMgmtToken,
            managementNodeId: value(after: "-trove-management-node") ?? savedProfile?.managementNodeId,
            managementPairingId: value(after: "-trove-management-pairing") ?? savedProfile?.managementPairingId,
            remoteSyncNodeId: value(after: "-trove-remote-sync-node") ?? savedProfile?.remoteSyncNodeId,
            remoteSyncPlatformSock: value(after: "-trove-remote-sync-sock") ?? savedProfile?.remoteSyncPlatformSock,
            remoteSyncPairingId: value(after: "-trove-remote-sync-pairing") ?? savedProfile?.remoteSyncPairingId,
            workspaceId: resolvedWorkspaceId,
            fileGrantToken: value(after: "-trove-grant"),
            mediaCacheRoot: value(after: "-trove-cache-root") ?? caches.path,
            libraryRoot: resolvedLibraryRoot,
            pairingId: value(after: "-trove-pairing") ?? savedProfile?.pairingId,
            fixturePath: value(after: "-trove-fixture"),
            storeDir: storeDir,
            nodeId: value(after: "-trove-node-id") ?? "apple-\(ProcessInfo.processInfo.hostName)",
            readOnlyCeiling: explicitReadOnly || (savedProfile?.readOnlyCeiling ?? false),
            localManagementAuthorized: savedProfile?.localManagementAuthorized,
            remoteManagementAuthorized: savedProfile?.remoteManagementAuthorized,
            autoCreateDefaultLocalLibrary: autoCreateLocal,
            hasExplicitTarget: target != nil
        )
    }

    var workspaceStorePath: String {
        URL(fileURLWithPath: storeDir, isDirectory: true)
            .appendingPathComponent("workspace-\(workspaceId).json")
            .path
    }

    var commandStorePath: String {
        URL(fileURLWithPath: storeDir, isDirectory: true)
            .appendingPathComponent("commands-\(workspaceId).json")
            .path
    }

    var pendingSaveAsLedgerPath: String {
        URL(fileURLWithPath: storeDir, isDirectory: true)
            .appendingPathComponent("pending-save-as-ledger.json")
            .path
    }

    /// Sanitizes a node or pairing identifier strictly into `[A-Za-z0-9._-]` (preventing path traversal)
    /// and appends a deterministic 64-bit FNV-1a hex suffix whenever sanitization or truncation occurs.
    static func sanitizedCachePathSegment(_ raw: String) -> String {
        let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        let source = trimmed.isEmpty ? "default" : trimmed
        var cleaned = ""
        cleaned.reserveCapacity(min(source.count, 48))
        var modified = trimmed.isEmpty
        for scalar in source.unicodeScalars {
            let allowed = (scalar.value >= 0x30 && scalar.value <= 0x39)
                || (scalar.value >= 0x41 && scalar.value <= 0x5A)
                || (scalar.value >= 0x61 && scalar.value <= 0x7A)
                || scalar == "." || scalar == "_" || scalar == "-"
            if allowed {
                cleaned.unicodeScalars.append(scalar)
            } else {
                cleaned.append("_")
                modified = true
            }
        }
        while cleaned.hasPrefix(".") {
            cleaned.removeFirst()
            modified = true
        }
        if cleaned.contains("..") {
            cleaned = cleaned.replacingOccurrences(of: "..", with: "_")
            modified = true
        }
        if cleaned.isEmpty {
            cleaned = "node"
            modified = true
        }
        if cleaned.count > 48 {
            cleaned = String(cleaned.prefix(48))
            modified = true
        }
        if modified {
            let hashHex = Self.fnv1a64Hex(source)
            return "\(cleaned)-\(hashHex)"
        }
        return cleaned
    }

    private static func fnv1a64Hex(_ input: String) -> String {
        var hash: UInt64 = 0xcbf2_9ce4_8422_2325
        for byte in input.utf8 {
            hash ^= UInt64(byte)
            hash &*= 0x0000_0100_0000_01b3
        }
        return String(format: "%016llx", hash)
    }

    /// Derives a deterministic isolated `weft-file-cache` directory under `baseRoot` for `role` (E01):
    /// - `.primary`: `<baseRoot>/primary`
    /// - `.pairedManagement(id)`: `<baseRoot>/paired-management/<sanitizedId>`
    /// - `.remoteSync(id)`: `<baseRoot>/remote-sync/<sanitizedId>`
    static func isolatedMediaCacheDirectory(baseRoot: String, role: TroveMediaCacheRole) -> String {
        let baseURL = URL(fileURLWithPath: baseRoot, isDirectory: true)
        switch role {
        case .primary:
            return baseURL.appendingPathComponent("primary", isDirectory: true).path
        case let .pairedManagement(identifier):
            let segment = sanitizedCachePathSegment(identifier)
            return baseURL
                .appendingPathComponent("paired-management", isDirectory: true)
                .appendingPathComponent(segment, isDirectory: true)
                .path
        case let .remoteSync(identifier):
            let segment = sanitizedCachePathSegment(identifier)
            return baseURL
                .appendingPathComponent("remote-sync", isDirectory: true)
                .appendingPathComponent(segment, isDirectory: true)
                .path
        }
    }

    static func ensureIsolatedMediaCacheDirectory(
        baseRoot: String,
        role: TroveMediaCacheRole,
        fileManager: FileManager = .default
    ) throws -> String {
        let path = isolatedMediaCacheDirectory(baseRoot: baseRoot, role: role)
        try fileManager.createDirectory(atPath: path, withIntermediateDirectories: true)
        return path
    }

    func isolatedMediaCacheDirectory(for role: TroveMediaCacheRole) -> String {
        Self.isolatedMediaCacheDirectory(baseRoot: mediaCacheRoot, role: role)
    }

    func ensureIsolatedMediaCacheDirectory(
        for role: TroveMediaCacheRole,
        fileManager: FileManager = .default
    ) throws -> String {
        try Self.ensureIsolatedMediaCacheDirectory(baseRoot: mediaCacheRoot, role: role, fileManager: fileManager)
    }
}

/// Ordered audio/playback directive recorded strictly in the sequence executed by `UiHostController`.
enum AudioDirectiveEvent: Sendable, Equatable {
    case muteAudioPane(paneId: String)
    case applyAudioState(paneId: String, volume: Float, effectiveMuted: Bool)
    case stopAudioTrack(paneId: String)
    case pauseMediaPane(paneId: String)
    case resumeMediaPane(paneId: String, positionMs: UInt64)
}

/// Implemented by every mounted `MediaStageViewController` so `UiHostController` can enforce
/// ordered audio ownership transitions, background pausing, auth-revocation detach, and multi-phase cooperative close drain.
@MainActor
protocol MediaStageDrainParticipant: AnyObject {
    var mediaPaneId: String { get }
    func applyMuteAudioImmediately() async
    func applyAudioState(volume: Float, effectiveMuted: Bool) async
    func stopAudioTrackImmediately() async
    func pauseMediaFromWorkspace()
    func resumeMediaFromWorkspace(positionMs: UInt64)
    func openMediaBindingFromWorkspace(_ binding: MediaPaneBinding, tabId: String)
    func openMediaSequenceFromWorkspace(_ sequence: MediaSequence, groupIndex: Int, memberIndex: Int, tabId: String)
    func detachProtectedMediaForAuthRevocation()
    func receiveMediaDrainProgress(pendingWork: [PendingMediaStageWork])
    func beginMediaClose()
    func finishMediaClose() -> [String]
}

extension MediaStageDrainParticipant {
    func receiveMediaDrainProgress(pendingWork: [PendingMediaStageWork]) {}

    func openMediaSequenceFromWorkspace(_ sequence: MediaSequence, groupIndex: Int, memberIndex: Int, tabId: String) {
        // Default fallback when a participant only implements single-binding open.
        switch sequence {
        case let .works(groups) where groups.indices.contains(groupIndex) && groups[groupIndex].members.indices.contains(memberIndex):
            openMediaBindingFromWorkspace(groups[groupIndex].members[memberIndex].asPaneBinding, tabId: tabId)
        case let .similarClusters(clusters) where clusters.indices.contains(groupIndex) && clusters[groupIndex].members.indices.contains(memberIndex):
            openMediaBindingFromWorkspace(clusters[groupIndex].members[memberIndex].target.asPaneBinding, tabId: tabId)
        case let .flat(items) where items.indices.contains(memberIndex):
            openMediaBindingFromWorkspace(items[memberIndex].asPaneBinding, tabId: tabId)
        default:
            break
        }
    }
}

extension PendingMediaStageWork {
    var isNativeDrainWork: Bool {
        switch work {
        case .retireNativeMedia, .stopAudio, .releaseSurfaces, .awaitBackendClose: true
        default: false
        }
    }
}

struct RowActionTarget: Equatable, Sendable {
    let rowId: String
    let itemId: String?
    let workId: String?
    let binding: RowBinding?

    init(_ row: ViewRow) {
        rowId = row.rowId
        itemId = row.itemId
        workId = row.workId
        binding = row.binding
    }
}

private extension ViewSnapshot {
    var selectedInspectorTarget: InspectorTarget? {
        // ExitSearch restores the row ID before replacing the search result page.
        guard phase == .ready, let selection else { return nil }
        let leaf = layout == .column && !search.isActive ? columnNavigator?.inspectorFile : nil
        guard let row = leaf?.rowId == selection ? leaf : rows.first(where: { $0.rowId == selection }) else {
            return nil
        }
        return InspectorTarget(
            rowId: row.rowId, itemId: row.itemId, workId: row.workId,
            artifactId: row.binding?.artifactId, bindingId: row.binding?.bindingId,
            fileId: row.binding?.fileId ?? row.mediaRef?.fileId,
            expectedHash: row.binding?.expectedHash ?? row.mediaRef?.expectedHash,
            expectedSize: row.binding?.expectedSize ?? row.mediaRef?.expectedSize
        )
    }
}

/// One owner per stage. The Rust driver starts its own deadline and issues
/// native directives. An interrupted stream can end the UI wait independently
/// while the retained driver task continues the real shutdown.
@MainActor
private final class MediaStageClose {
    private let signal: AsyncStream<UiCloseReport>.Continuation
    let outcome: Task<[String], Never>

    init(
        driver: (any UiMediaStageDriver)?,
        participant: (any MediaStageDrainParticipant)?,
        flushBeforeClose: (@MainActor () async -> Void)? = nil
    ) {
        let (reports, signal) = AsyncStream<UiCloseReport>.makeStream(bufferingPolicy: .bufferingOldest(1))
        self.signal = signal
        participant?.beginMediaClose()
        Task { @MainActor in
            defer { signal.finish() }
            await flushBeforeClose?()
            do {
                if let driver {
                    let report = try await driver.close()
                    signal.yield(report)
                } else {
                    signal.yield(UiCloseReport(clean: false, errors: ["Missing media stage driver"]))
                }
            } catch {
                signal.yield(UiCloseReport(clean: false, errors: [error.localizedDescription]))
            }
        }
        outcome = Task { @MainActor in
            var iterator = reports.makeAsyncIterator()
            let report = await iterator.next()
            var errors = participant?.finishMediaClose() ?? []
            if let report {
                if !report.clean && report.errors.isEmpty { errors.append("Media close was not acknowledged") }
                errors.append(contentsOf: report.errors)
            } else {
                errors.append("Media close report was lost")
            }
            return errors
        }
    }

    func interrupted(_ reason: String) {
        signal.yield(UiCloseReport(clean: false, errors: [reason]))
        signal.finish()
    }
}

/// Monotonic `(generation, revision)` watermark rejecting out-of-order or stale snapshot envelopes.
struct EnvelopeWatermark: Sendable, Equatable {
    private(set) var generation: UInt64 = 0
    private(set) var revision: UInt64 = 0
    private(set) var hasReceived: Bool = false

    mutating func shouldAcceptRows(_ envelope: UiSnapshotEnvelope) -> Bool {
        if hasReceived && generation == envelope.generation && revision == envelope.revision { return false }
        return shouldAccept(revision: envelope.revision, generation: envelope.generation)
    }

    mutating func shouldAccept(revision newRevision: UInt64, generation newGeneration: UInt64) -> Bool {
        if !hasReceived {
            hasReceived = true
            generation = newGeneration
            revision = newRevision
            return true
        }
        if newGeneration < generation {
            return false
        }
        if newGeneration == generation && newRevision < revision {
            return false
        }
        generation = newGeneration
        revision = newRevision
        return true
    }
}

enum UiHostError: Error, LocalizedError, Sendable {
    case managementUnavailable
    case viewEditorUnavailable
    case alreadyClosed

    var errorDescription: String? {
        switch self {
        case .managementUnavailable:
            return "Management sessions require a live TroveUiApp connection."
        case .viewEditorUnavailable:
            return "View editor requires a live TroveUiApp connection."
        case .alreadyClosed:
            return "UiHostController has already been closed."
        }
    }
}

/// Central `@MainActor` coordinator bridging Rust `TroveUiApp` / `TroveUi*` streams and pure UIKit controllers.
/// Owns NO business state or layout math: it decodes immutable Rust snapshots, dispatches typed JSON intents,
/// propagates cross-session Rust facts, enforces ordered audio directives, and runs cooperative close drain.
@MainActor
final class UiHostController {
    let appDriver: any UiAppDriver
    let library: TroveLibrary?
    #if TROVE_LIBERIKA
    private(set) var onlineMedia: TroveMediaBrowser?

    private func bindOnlineMedia() async {
        guard let uiApp, permissionsInitialized, !isClosed, !isAuthorizationRevoked, closeTask == nil else { return }
        do {
            let available = try await uiApp.onlineMedia()
            guard !isClosed, !isAuthorizationRevoked, closeTask == nil else { return }
            onlineMedia = available
            if !isBackgrounded { try await available?.subscriptions().startScheduler() }
        } catch { recordError(error) }
    }
    #endif
    let uiApp: TroveUiApp?
    let launchConfiguration: TroveLaunchConfiguration?

    let workspaceDriver: any UiWorkspaceDriver
    let actionCenterDriver: any UiActionCenterDriver
    let connectionDriver: any UiConnectionDriver
    let thumbnailsDriver: any UiThumbnailsDriver
    /// Unified Rust coordinator handle powering Sinks 1–5, 8, 9a when backed by a live `TroveUiApp`.
    let coordinatorDriver: (any UiCoordinatorDriver)?
    /// Unified Rust dual-class command journal handle powering Sinks 9b & 10a when backed by a live `TroveUiApp`.
    let commandJournalDriver: (any UiCommandJournalDriver)?

    private(set) var workspaceSnapshot: WorkspaceSnapshot?
    private(set) var actionCenterSnapshot: ActionCenterSnapshot?
    private(set) var connectionSnapshot: ConnectionSnapshot?
    private(set) var thumbnailSnapshot: ThumbnailWindowSnapshot?
    private(set) var managementSnapshot: ManagementSnapshot?
    private(set) var targetStatus: TargetStatusSnapshot?
    private(set) var viewsCatalog: ViewListEnvelope = .init()
    private(set) var lastErrorMessage: String?
    private(set) var isClosed = false
    private(set) var isAuthorizationRevoked = false
    private(set) var remoteSyncLibrary: TroveLibrary?
    private(set) var managementPairedLibrary: TroveLibrary?
    private var auxiliaryRemoteSyncCloser: (any CloseableLibraryHandle)?
    private var auxiliaryManagementPairedCloser: (any CloseableLibraryHandle)?
    private(set) var consumedViewActionRequests: [ViewActionRequestedFact] = []
    private var closeTask: Task<UiCloseReport, Never>?
    weak var presentedEditorDriver: (any UiViewEditorDriver)?
    private var pendingEditorOperations = 0
    private var editorDrain: CheckedContinuation<Void, Never>?

    private func finishEditorOperation() {
        pendingEditorOperations -= 1
        if pendingEditorOperations == 0 {
            editorDrain?.resume()
            editorDrain = nil
        }
    }

    private enum AttachedManagementMode {
        case none
        case localUnix
        case remotePaired
        case external
    }

    private(set) var managementDriver: (any UiManagementDriver)?
    private var attachedManagementMode: AttachedManagementMode = .none
    private var managementAttachmentGeneration: UInt64 = 0
    private var managementWatermark = EnvelopeWatermark()
    private var managementTasks: [Task<Void, Never>] = []
    private var lastSyncedJobsBadge: JobsBadge?

    /// Injectable connector for independent paired remote management libraries (P1-2 / E01).
    /// Production defaults to `TroveLibrary.connectDaemon(..., location: .pair(pairingId:))`.
    var pairedManagementLibraryConnector: ((
        _ platformSock: String,
        _ managementSock: String?,
        _ workspaceId: String,
        _ fileGrantToken: String?,
        _ mediaCacheRoot: String,
        _ pairingId: String
    ) async throws -> TroveLibrary)?

    /// Injectable connector for independent paired remote sync libraries (E01).
    /// Production defaults to `TroveLibrary.connectDaemon(..., location: .pair(pairingId:))`.
    var remoteSyncLibraryConnector: ((
        _ platformSock: String,
        _ managementSock: String?,
        _ workspaceId: String,
        _ fileGrantToken: String?,
        _ mediaCacheRoot: String,
        _ pairingId: String
    ) async throws -> TroveLibrary)?

    /// Optional injectable factory for `UiViewEditorDriver` (production defaults to `appDriver.openViewEditorDriver`).
    var viewEditorDriverFactory: ((String?, Bool) async throws -> any UiViewEditorDriver)?

    /// Timeout used by toolbar `saveViewAsNew` before pausing to preserve the pending Save-As ledger (F03).
    var toolbarSaveAsTimeout: Duration = .seconds(5)

    /// Atomic file path for persisting `PendingSaveAsLedger` JSON across restarts (F03 / P1-2).
    let pendingSaveAsLedgerPath: String?
    /// True if loading/restoring an existing ledger file failed (mismatch/corruption) so we NEVER overwrite it (P1-2).
    private(set) var pendingSaveAsLedgerRestoreFailed: Bool = false
    /// Source view IDs (openable view refs) with an unresolved toolbar Save-As awaiting reconciliation (F03).
    private(set) var pendingToolbarSaveAsSourceViewIds: Set<String> = []
    /// Tracks an unresolved Save-As originating from an unsaved new-view editor (`source_item_id == nil`).
    private(set) var hasPendingNewViewSaveAs: Bool = false
    /// Gate ensuring launch read-only / management permissions are enforced on Rust BEFORE any stream/reconcile write runs (P0-1).
    private(set) var permissionsInitialized: Bool = false
    private var coreStreamsStarted: Bool = false
    /// Retain the presented identity across the asynchronous action_requested fact.
    private var pendingRowActions: [String: (sessionId: String, target: RowActionTarget, payload: String?)] = [:]
    private var isReconcilingPendingSaveAs = false

    /// Identifies an attached auxiliary daemon endpoint so repeated Apply reuses unchanged live connections
    /// and endpoint changes cleanly drain/close the previous handle before reopening `weft-file-cache` (E01 / P1-1).
    private struct AttachedEndpointKey: Equatable {
        let role: TroveMediaCacheRole
        let platformSock: String
        let managementSock: String?
        let workspaceId: String
        let pairingId: String
        let nodeId: String
        let token: String?
        let fileGrantToken: String?
        let isolatedCacheRoot: String
    }

    private var attachedRemoteSyncEndpointKey: AttachedEndpointKey?
    private var attachedManagementPairedEndpointKey: AttachedEndpointKey?
    private let remoteSyncAttachLock = MainActorAsyncLock()
    private let managementPairedAttachLock = MainActorAsyncLock()

    /// True whenever a read-only ceiling or write-view restriction blocks mutating view writes (P0-1).
    var isReadOnlyEnforced: Bool {
        (launchConfiguration?.readOnlyCeiling == true)
            || (targetStatus?.readOnlyCeiling == true)
            || (targetStatus?.canWriteViews == false)
    }

    private var hasAnyPendingSaveAsSources: Bool {
        !pendingToolbarSaveAsSourceViewIds.isEmpty || hasPendingNewViewSaveAs
    }

    /// Optional injectable thumbnail decoder for tests (production decodes via `TroveLibrary.openMediaTarget` + `AppleImagePipeline`).
    var thumbnailDecoder: (@Sendable (ThumbnailRequest) async throws -> (CGImage, UInt64))?

    /// Whether the current workspace/user is permitted to publish Finder directory mounts in the View Editor.
    var canPublishMounts: Bool = false

    /// Ordered execution log of workspace audio/playback work directives (verified in tests for B04).
    private(set) var audioEventLog: [AudioDirectiveEvent] = []

    // Per-pane / per-session driver registries.
    private var viewDrivers: [String: any UiViewDriver] = [:]
    private var viewSnapshots: [String: ViewSnapshot] = [:]
    private var pendingSearchExits: Set<String> = []
    private var viewWatermarks: [String: EnvelopeWatermark] = [:]
    private var viewTasks: [String: [Task<Void, Never>]] = [:]
    /// Coalesces concurrent `ensureViewSession(sessionId:)` calls so split-pane clone & ViewPane load share ONE open (P1-8).
    private var inFlightViewOpens: [String: Task<ViewSnapshot?, Error>] = [:]

    private var inspectorDrivers: [String: any UiInspectorDriver] = [:]
    private var inspectorSnapshots: [String: InspectorSnapshot] = [:]
    private var inspectorWatermarks: [String: EnvelopeWatermark] = [:]
    private var inspectorTasks: [String: Task<Void, Never>] = [:]

    private var memoryWarning: AnyCancellable?
    var disableImagePrefetchForTesting = false
    private struct MediaDrainState {
        var closePhase: MediaStageClosePhase = .idle
        var hasPendingDrainWork: Bool = false
        var backendCloseSubmitted: Bool = false
    }

    private var mediaStageDrivers: [String: any UiMediaStageDriver] = [:]
    private var mediaStageSnapshots: [String: MediaStageSnapshot] = [:]
    private var mediaDrainStates: [String: MediaDrainState] = [:]
    private var mediaStageWatermarks: [String: EnvelopeWatermark] = [:]
    private var mediaStageTasks: [String: [Task<Void, Never>]] = [:]
    private var mediaStageCloses: [String: MediaStageClose] = [:]

    private var mediaParticipants: [String: WeakMediaParticipant] = [:]
    /// Strongly retains retiring media stage controllers until both native drain and Rust `UiCloseReport` settle (3A-P0-2).
    private var retiringMediaParticipants: [String: any MediaStageDrainParticipant] = [:]

    /// Pending Rust view source recorded on `media_open_ready` / inspector member open so
    /// `open_media_in_pane` opens the full Rust-backed multi-member continuous sequence (B03).
    private struct PendingMediaOpenSource {
        let sessionId: String
        let queryGeneration: UInt64
        let target: MediaOpenTarget
        let memberIndex: UInt32?
    }
    private var pendingMediaOpenSourcesByKey: [String: PendingMediaOpenSource] = [:]
    private var sequenceOpenedPaneIds: Set<String> = []

    /// Authorized imported D06 batch contexts keyed by `runCommandId` carrying `workIds`,
    /// exact newly added/updated `batchMemberIds`, and `pendingSyncFileIds`.
    private var pendingBatchContextsByRunId: [String: BatchViewOpenContext] = [:]

    /// Monotonic generation counter for per-pane thumbnail viewport dispatches into Rust (Sink 5).
    private var aggregatedThumbnailGeneration: UInt64 = 0
    private struct StagedThumbnail {
        let leaseId: String
        let key: ThumbnailKey
        let generation: UInt64
        let image: UIImage
    }

    private var pendingWorkspaceWork: [PendingWorkspaceWork] = []
    private var submittedWorkspaceReplies: [HostTask: String] = [:]
    private var workspaceWorkTask: Task<Void, Never>?
    private var workspaceCleanup: Task<Void, Never>?
    private var activeThumbnailTasks: [HostTask: Task<Void, Never>] = [:]
    private var revokedThumbnailPendingWork: Set<HostTask> = []
    private var stagedThumbnails: [HostTask: StagedThumbnail] = [:]
    private var visibleLeaseByKey: [ThumbnailKey: String] = [:]
    private var deliveredThumbnailReplies: [HostTask: ThumbnailReply] = [:]
    private var submittedMediaReplies: [HostTask: String] = [:]
    // Rust can retain a lease across viewport generations. Hold the image
    // until its exact release, independently of whether it is on screen.
    private var adoptedThumbnails: [String: StagedThumbnail] = [:]
    private(set) var decodedThumbnails: [ThumbnailKey: UIImage] = [:]

    /// Active view editors registered so auth revocation can immediately close & clear them (3A-P0-1).
    private var activeViewEditorInvalidators: [UUID: @MainActor () async -> Void] = [:]

    private var workspaceWatermark = EnvelopeWatermark()
    private var actionCenterWatermark = EnvelopeWatermark()
    private var connectionWatermark = EnvelopeWatermark()
    private var thumbnailWatermark = EnvelopeWatermark()

    private var thumbnailStreams: [Task<Void, Never>] = []
    private var coreTasks: [Task<Void, Never>] = []
    #if TROVE_UI_SMOKE
    private var smokeRecordingStart: Task<Bool, Never>?
    #endif
    private var isBackgrounded = false

    // Multi-observer registrations.
    private var workspaceObservers: [UUID: (WorkspaceSnapshot) -> Void] = [:]
    private var actionCenterObservers: [UUID: (ActionCenterSnapshot) -> Void] = [:]
    private var connectionObservers: [UUID: (ConnectionSnapshot) -> Void] = [:]
    private var thumbnailObservers: [UUID: (ThumbnailWindowSnapshot) -> Void] = [:]
    private var thumbnailImageObservers: [UUID: (ThumbnailKey, UIImage?) -> Void] = [:]
    private var managementObservers: [UUID: (ManagementSnapshot) -> Void] = [:]
    private var managementClearedObservers: [UUID: () -> Void] = [:]
    private var targetStatusObservers: [UUID: (TargetStatusSnapshot) -> Void] = [:]
    private var viewsCatalogObservers: [UUID: (ViewListEnvelope) -> Void] = [:]
    private var viewActionRequestedObservers: [UUID: (ViewActionRequestedFact) -> Void] = [:]
    private var viewActionFailedObservers: [String: [UUID: (ViewActionFailedFact) -> Void]] = [:]
    private var viewRerandomizedObservers: [UUID: (ViewReRandomizedFact) -> Void] = [:]
    private var conflictObservers: [UUID: (ConflictRequiresReloadFact) -> Void] = [:]
    private var authRevokedObservers: [UUID: (String) -> Void] = [:]
    private var viewObservers: [String: [UUID: (ViewSnapshot) -> Void]] = [:]
    private var inspectorObservers: [String: [UUID: (InspectorSnapshot) -> Void]] = [:]
    private var inspectorWriteRejectedObservers: [String: [UUID: (String, String) -> Void]] = [:]
    private var mediaStageObservers: [String: [UUID: (MediaStageSnapshot) -> Void]] = [:]
    private var mediaWorkObservers: [String: [UUID: (PendingMediaStageWork) -> Void]] = [:]
    private var mediaCancelObservers: [String: [UUID: (UInt64) -> Void]] = [:]

    // MARK: - Wave 3B Extension Hooks

    /// Invoked when the user triggers `+ New View` or `Edit View` (passes `nil` for new view or `viewId` to edit).
    var onOpenViewEditor: ((String?) -> Void)?

    /// Invoked when the user selects `Subscriptions`, `Routes`, or `Jobs` management section.
    var onOpenManagementSection: ((ManagementSection) -> Void)?

    /// Invoked when the user opens the Targets & Execution Node configuration sheet.
    var onOpenTargetConfiguration: (() -> Void)?
    var onReconnectLocalService: (@MainActor @Sendable () -> Void)?

    /// Optional error presentation hook for surfacing fatal quit/dispatch errors to the active scene.
    var onErrorPresented: ((String) -> Void)?

    private final class WeakMediaParticipant {
        weak var value: (any MediaStageDrainParticipant)?
        init(_ value: any MediaStageDrainParticipant) { self.value = value }
    }

    // MARK: - Initialization & Production Factories

    init(
        appDriver: any UiAppDriver,
        library: TroveLibrary? = nil,
        uiApp: TroveUiApp? = nil,
        launchConfiguration: TroveLaunchConfiguration? = nil,
        persistedWorkspaceJson: String? = nil,
        workspaceStorePath: String? = nil,
        pendingSaveAsLedgerPath: String? = nil,
        deferConnectionBootstrap: Bool = false
    ) throws {
        self.appDriver = appDriver
        self.library = library
        self.uiApp = uiApp
        self.launchConfiguration = launchConfiguration
        if let explicitLedgerPath = pendingSaveAsLedgerPath {
            self.pendingSaveAsLedgerPath = explicitLedgerPath
        } else if let cfg = launchConfiguration {
            self.pendingSaveAsLedgerPath = try Self.scopedPendingSaveAsLedgerPath(
                storeDir: cfg.storeDir,
                appDriver: appDriver
            )
        } else {
            self.pendingSaveAsLedgerPath = nil
        }

        let storePath = workspaceStorePath ?? launchConfiguration?.workspaceStorePath
        let persisted = persistedWorkspaceJson ?? Self.loadPersistedWorkspace(at: storePath)

        self.workspaceDriver = try appDriver.openWorkspaceDriver(persistedJson: persisted, storePath: storePath)
        self.actionCenterDriver = try appDriver.openActionCenterDriver()
        self.connectionDriver = try appDriver.openConnectionDriver()
        self.thumbnailsDriver = try appDriver.openThumbnailsDriver()
        // P1-8: `workspaceDriver` is the sole disk persistence owner for `workspace-<workspaceId>.json`.
        // Pass `workspaceStorePath: nil` to the auxiliary coordinator so two WorkspaceStore instances
        // NEVER race or clobber the same workspace JSON file on disk.
        self.coordinatorDriver = try? appDriver.openCoordinatorDriver(
            persistedWorkspaceJson: persisted,
            workspaceStorePath: nil
        )
        self.commandJournalDriver = try? appDriver.openCommandJournalDriver(storageDir: nil)

        memoryWarning = NotificationCenter.default.publisher(for: UIApplication.didReceiveMemoryWarningNotification)
            .sink { [weak self] _ in
                Task { @MainActor in self?.discardAdjacentImages() }
            }
        bootstrapInitialSnapshots()
        do {
            try restorePendingSaveAsLedger()
        } catch {
            pendingSaveAsLedgerRestoreFailed = true
            recordError(error)
        }

        if deferConnectionBootstrap {
            // Async factories (`initializeLocal`, `connectDaemon`, `openExisting`, `openDefaultOrConfigured`)
            // explicitly await `completeInitialBootstrap()` so `readOnlyCeiling` and management auth are
            // enforced on Rust BEFORE starting connection streams or running any reconciliation (P0-1)!
            permissionsInitialized = false
        } else if launchConfiguration?.readOnlyCeiling == true {
            // Direct `init` under read-only launch configuration: enforce read-only ceiling on Rust FIRST
            // inside one ordered bootstrap task before starting streams / connection verification (P0-1)!
            permissionsInitialized = false
            coreTasks.append(Task { @MainActor [weak self] in
                await self?.completeInitialBootstrap(reloadCatalog: false)
            })
        } else {
            permissionsInitialized = true
            startCoreStreamsOnce()
            coreTasks.append(Task { @MainActor [weak self] in
                await self?.verifyInitialConnectionIfNeeded()
            })
        }
    }

    private func startCoreStreamsOnce() {
        guard !coreStreamsStarted else { return }
        coreStreamsStarted = true
        startCoreStreams()
    }

    /// Applies launch-time read-only & management authorization ceilings on Rust BEFORE starting
    /// connection streams, verifying connection, or triggering any pending Save-As reconciliation (P0-1).
    func completeInitialBootstrap(reloadCatalog: Bool = true) async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        if let cfg = launchConfiguration {
            if cfg.readOnlyCeiling {
                _ = await setReadOnlyCeiling(true)
            }
            if let localMgmt = cfg.localManagementAuthorized,
               let remoteMgmt = cfg.remoteManagementAuthorized
            {
                _ = await setManagementAuthorization(
                    localManagement: localMgmt,
                    remoteManagement: remoteMgmt,
                    managementNodeId: cfg.managementNodeId
                )
            }
        }
        permissionsInitialized = true
        startCoreStreamsOnce()
        #if TROVE_LIBERIKA
        await bindOnlineMedia()
        #endif
        await verifyInitialConnectionIfNeeded()
        if reloadCatalog {
            await reloadViewsCatalog()
        }
        if !isReadOnlyEnforced && connectionSnapshot?.phase == .connected && hasAnyPendingSaveAsSources {
            await reconcileAllPendingSaveAs()
        }
    }

    /// Dispatches `ConnectionIntent.connect` when the Rust connection session initializes in `.connecting`
    /// so startup transitions cleanly to verified `Connected` / `LocalOnly` instead of hanging in `Connecting` (P1-3).
    func verifyInitialConnectionIfNeeded() async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        if connectionSnapshot?.phase == .connecting {
            _ = await dispatchConnection(.connect)
        } else if connectionSnapshot?.phase == .connected {
            // The initial snapshot arrived before permissions and stream observation.
            await reconcileConnectedActions()
        }
    }

    private func reconcileConnectedActions() async {
        guard permissionsInitialized, connectionSnapshot?.phase == .connected,
              let snapshot = actionCenterSnapshot, snapshot.unresolvedCount > 0 else { return }
        _ = await dispatchAction(.reconcilePending)
    }

    /// Resolves whether startup connects to a live daemon, opens an existing `library.sqlite`,
    /// or initializes a brand-new local library root via `TroveLibrary.initializeLocal` (P1-1).
    static func resolveBootstrapMode(
        configuration: TroveLaunchConfiguration,
        fileManager: FileManager = .default
    ) -> LocalLibraryBootstrapMode {
        if let sock = configuration.platformSock?.trimmingCharacters(in: .whitespacesAndNewlines),
           !sock.isEmpty
        {
            return .connectDaemon(platformSock: sock)
        }
        let root = configuration.libraryRoot
            ?? TroveLaunchConfiguration.defaultLocalLibraryRoot(storeDir: configuration.storeDir)
        let dbPath = URL(fileURLWithPath: root, isDirectory: true)
            .appendingPathComponent("library.sqlite")
            .path
        if fileManager.fileExists(atPath: dbPath) {
            return .openExisting(root: root)
        }
        return .initializeLocal(root: root)
    }

    /// Initializes a brand-new local synced Trove library on first unprovisioned launch via `TroveLibrary.initializeLocal` (P1-1).
    /// Note: `weft_host::RootLease::open(root, initialize: true)` requires creating `root` itself with `0o700`,
    /// so Swift creates ONLY the parent directory (and removes an empty pre-existing placeholder dir if present).
    static func initializeLocal(configuration: TroveLaunchConfiguration) async throws -> UiHostController {
        let root = configuration.libraryRoot
            ?? TroveLaunchConfiguration.defaultLocalLibraryRoot(storeDir: configuration.storeDir)
        let rootURL = URL(fileURLWithPath: root, isDirectory: true)
        let parentURL = rootURL.deletingLastPathComponent()
        try FileManager.default.createDirectory(
            atPath: configuration.storeDir,
            withIntermediateDirectories: true
        )
        try FileManager.default.createDirectory(
            at: parentURL,
            withIntermediateDirectories: true
        )
        if FileManager.default.fileExists(atPath: root),
           let contents = try? FileManager.default.contentsOfDirectory(atPath: root),
           contents.isEmpty
        {
            try? FileManager.default.removeItem(atPath: root)
        }
        let library = try await TroveLibrary.initializeLocal(
            root: root,
            workspaceId: configuration.workspaceId
        )
        let uiApp = try TroveUiApp.fromLibrary(
            library: library,
            nodeId: configuration.nodeId,
            commandStorePath: configuration.commandStorePath
        )
        let controller = try UiHostController(
            appDriver: uiApp,
            library: library,
            uiApp: uiApp,
            launchConfiguration: configuration,
            deferConnectionBootstrap: true
        )
        await controller.completeInitialBootstrap(reloadCatalog: true)
        return controller
    }

    /// Connects to a running local/remote Trove daemon over Unix sockets and initializes `TroveUiApp`.
    static func connectDaemon(
        configuration: TroveLaunchConfiguration,
        libraryConnector: ((
            _ platformSock: String,
            _ managementSock: String?,
            _ workspaceId: String,
            _ fileGrantToken: String?,
            _ mediaCacheRoot: String,
            _ location: LibraryLocation
        ) async throws -> TroveLibrary)? = nil
    ) async throws -> UiHostController {
        guard let platformSock = configuration.platformSock else {
            throw UiError(code: .invalidArgument, message: "Missing -trove-platform-sock argument")
        }
        try FileManager.default.createDirectory(
            atPath: configuration.storeDir,
            withIntermediateDirectories: true
        )
        let primaryCacheRoot = try configuration.ensureIsolatedMediaCacheDirectory(for: .primary)
        let location: LibraryLocation = configuration.pairingId.map { .pair(pairingId: $0) } ?? .local
        let library: TroveLibrary
        if let libraryConnector {
            library = try await libraryConnector(
                platformSock,
                configuration.managementSock,
                configuration.workspaceId,
                configuration.fileGrantToken,
                primaryCacheRoot,
                location
            )
        } else {
            library = try await TroveLibrary.connectDaemon(
                platformSock: platformSock,
                managementSock: configuration.managementSock,
                workspaceId: configuration.workspaceId,
                fileGrantToken: configuration.fileGrantToken,
                mediaCacheRoot: primaryCacheRoot,
                location: location
            )
        }
        let uiApp = try TroveUiApp.fromLibrary(
            library: library,
            nodeId: configuration.nodeId,
            commandStorePath: configuration.commandStorePath
        )
        let controller = try UiHostController(
            appDriver: uiApp,
            library: library,
            uiApp: uiApp,
            launchConfiguration: configuration,
            deferConnectionBootstrap: true
        )
        await controller.completeInitialBootstrap(reloadCatalog: true)
        return controller
    }

    /// Opens an existing local Trove library root and initializes `TroveUiApp`.
    static func openExisting(configuration: TroveLaunchConfiguration) async throws -> UiHostController {
        guard let libraryRoot = configuration.libraryRoot else {
            throw UiError(code: .invalidArgument, message: "Missing -trove-library-root argument")
        }
        try FileManager.default.createDirectory(
            atPath: configuration.storeDir,
            withIntermediateDirectories: true
        )
        let location: LibraryLocation = configuration.pairingId.map { .pair(pairingId: $0) } ?? .local
        let library = try await TroveLibrary.openExisting(
            root: libraryRoot,
            workspaceId: configuration.workspaceId,
            location: location
        )
        let uiApp = try TroveUiApp.fromLibrary(
            library: library,
            nodeId: configuration.nodeId,
            commandStorePath: configuration.commandStorePath
        )
        let controller = try UiHostController(
            appDriver: uiApp,
            library: library,
            uiApp: uiApp,
            launchConfiguration: configuration,
            deferConnectionBootstrap: true
        )
        await controller.completeInitialBootstrap(reloadCatalog: true)
        return controller
    }

    /// Opens either the configured daemon/existing library OR initializes a brand-new default
    /// local synced library workspace on regular launch without arguments, while applying
    /// independent remote sync peer & management execution node configuration without blocking local mode.
    static func openDefaultOrConfigured(configuration: TroveLaunchConfiguration) async throws -> UiHostController {
        let controller: UiHostController
        #if TROVE_UI_SMOKE
        guard let launch = SmokeLaunch.current, configuration.platformSock == nil,
              launch.canOpenExisting(libraryPath: configuration.libraryRoot, workspaceId: configuration.workspaceId)
        else {
            let reason = "Missing or mismatched smoke library"
            SmokeLaunch.current?.save("error", ["reason": reason])
            throw UiError(code: .invalidArgument, message: reason)
        }
        // Never fall back to initialization, even if the database disappears after validation.
        controller = try await openExisting(configuration: configuration)
        #else
        switch resolveBootstrapMode(configuration: configuration) {
        case .connectDaemon:
            controller = try await connectDaemon(configuration: configuration)
        case let .openExisting(root):
            let effectiveConfig = configurationWithResolvedLibraryRoot(configuration, root: root)
            controller = try await openExisting(configuration: effectiveConfig)
        case let .initializeLocal(root):
            let effectiveConfig = configurationWithResolvedLibraryRoot(configuration, root: root)
            controller = try await initializeLocal(configuration: effectiveConfig)
        }
        #endif

        // Permissions (`readOnlyCeiling` & `setManagementAuthorization`) were already applied by
        // `completeInitialBootstrap()` before connection streams or Save-As reconciliation started (P0-1).
        if let localMgmt = configuration.localManagementAuthorized,
           let remoteMgmt = configuration.remoteManagementAuthorized
        {
            _ = localMgmt
            // P1-2: Auto-attach configured independent paired remote management library when authorized!
            if remoteMgmt,
               let token = configuration.managementToken?.trimmingCharacters(in: .whitespacesAndNewlines),
               !token.isEmpty
            {
                if let mgmtPairing = configuration.managementPairingId?.trimmingCharacters(in: .whitespacesAndNewlines),
                   !mgmtPairing.isEmpty,
                   let mgmtPlatformSock = (configuration.platformSock ?? configuration.remoteSyncPlatformSock ?? configuration.managementSock)?
                    .trimmingCharacters(in: .whitespacesAndNewlines),
                   !mgmtPlatformSock.isEmpty
                {
                    do {
                        _ = try await controller.attachManagementPairedEndpoint(
                            managementNodeId: configuration.managementNodeId ?? mgmtPairing,
                            managementPairingId: mgmtPairing,
                            platformSock: mgmtPlatformSock,
                            managementSock: configuration.managementSock,
                            managementToken: token,
                            workspaceId: configuration.workspaceId,
                            fileGrantToken: configuration.fileGrantToken,
                            mediaCacheRoot: configuration.mediaCacheRoot
                        )
                    } catch {
                        controller.recordError(error)
                    }
                }
            }
        }
        // Attach optional independent remote sync peer without blocking local library startup if NAS is offline!
        if let syncNode = configuration.remoteSyncNodeId,
           !syncNode.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
           let syncSock = configuration.remoteSyncPlatformSock ?? configuration.platformSock,
           let syncPairing = configuration.remoteSyncPairingId
        {
            do {
                _ = try await controller.attachRemoteSyncEndpoint(
                    remoteNodeId: syncNode,
                    remotePairingId: syncPairing,
                    platformSock: syncSock,
                    managementSock: configuration.managementSock,
                    workspaceId: configuration.workspaceId,
                    fileGrantToken: configuration.fileGrantToken,
                    mediaCacheRoot: configuration.mediaCacheRoot
                )
            } catch {
                // Keep local synced library usable even when remote NAS is disconnected!
                _ = await controller.dispatchConnection(.disconnect(reason: "Remote sync peer unreachable: \(error.localizedDescription)"))
            }
        }
        _ = controller.refreshTargetStatus()
        return controller
    }

    private static func configurationWithResolvedLibraryRoot(
        _ configuration: TroveLaunchConfiguration,
        root: String
    ) -> TroveLaunchConfiguration {
        TroveLaunchConfiguration(
            platformSock: nil,
            managementSock: configuration.managementSock,
            managementToken: configuration.managementToken,
            managementNodeId: configuration.managementNodeId,
            managementPairingId: configuration.managementPairingId,
            remoteSyncNodeId: configuration.remoteSyncNodeId,
            remoteSyncPlatformSock: configuration.remoteSyncPlatformSock,
            remoteSyncPairingId: configuration.remoteSyncPairingId,
            workspaceId: configuration.workspaceId,
            fileGrantToken: configuration.fileGrantToken,
            mediaCacheRoot: configuration.mediaCacheRoot,
            libraryRoot: root,
            pairingId: configuration.pairingId,
            fixturePath: configuration.fixturePath,
            storeDir: configuration.storeDir,
            nodeId: configuration.nodeId,
            readOnlyCeiling: configuration.readOnlyCeiling,
            localManagementAuthorized: configuration.localManagementAuthorized,
            remoteManagementAuthorized: configuration.remoteManagementAuthorized,
            autoCreateDefaultLocalLibrary: configuration.autoCreateDefaultLocalLibrary,
            hasExplicitTarget: configuration.hasExplicitTarget
        )
    }

    private static func loadPersistedWorkspace(at path: String?) -> String? {
        loadPersistedFile(at: path)
    }

    private static func loadPersistedFile(at path: String?) -> String? {
        guard let path, FileManager.default.fileExists(atPath: path) else { return nil }
        return try? String(contentsOfFile: path, encoding: .utf8)
    }

    /// Derives a per-(library_identity, workspace_id) ledger file inside `storeDir` using SHA-256
    /// so switching libraries or workspaces NEVER collides with or overwrites another library's pending ledger (P1-2).
    static func scopedPendingSaveAsLedgerPath(
        storeDir: String,
        appDriver: any UiAppDriver
    ) throws -> String {
        let exported = try appDriver.exportPendingSaveAsLedgerJson()
        guard let root = try JSONSerialization.jsonObject(with: Data(exported.utf8)) as? [String: Any],
              let libraryIdentity = root["library_identity"] as? String, !libraryIdentity.isEmpty,
              let workspaceId = root["workspace_id"] as? String, !workspaceId.isEmpty else {
            throw UiError(code: .failedPrecondition, message: "Missing library or workspace identity for pending Save-As commands.")
        }
        let digest = SHA256.hash(data: Data("\(libraryIdentity)\0\(workspaceId)".utf8))
        let hexPrefix = digest.prefix(12).map { String(format: "%02x", $0) }.joined()
        return URL(fileURLWithPath: storeDir, isDirectory: true)
            .appendingPathComponent("pending-save-as-ledger-\(hexPrefix).json")
            .path
    }

    /// Converts a Rust ledger `source_item_id` (which uses `"builtin:<alias>"` for unpersisted built-in views)
    /// into the canonical openable view reference accepted by `ViewReference::parse` (P1-3).
    static func openableViewReference(fromLedgerSourceKey raw: String) -> String {
        let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed.hasPrefix("builtin:") {
            return String(trimmed.dropFirst("builtin:".count))
        }
        return trimmed
    }

    /// Parses pending Save-As source references from an exported Rust `PendingSaveAsLedger` wire JSON
    /// so auto-reconcile on reconnect / foreground works cleanly for both persisted AND built-in views (F03 / P1-3).
    private static func extractPendingSaveAsSources(fromLedgerJson json: String) -> (viewIds: [String], hasNewViewEntry: Bool) {
        guard let data = json.data(using: .utf8),
              let root = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let entries = root["entries"] as? [[String: Any]]
        else { return ([], false) }
        var ids: [String] = []
        var hasNew = false
        for entry in entries {
            let keySrc = (entry["key"] as? [String: Any])?["source_item_id"] as? String
            let cmdSrc = (entry["command"] as? [String: Any])?["source_item_id"] as? String
            if let raw = keySrc ?? cmdSrc, !raw.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                let openable = openableViewReference(fromLedgerSourceKey: raw)
                if !openable.isEmpty {
                    ids.append(openable)
                }
            } else {
                hasNew = true
            }
        }
        return (ids, hasNew)
    }

    private func restorePendingSaveAsLedger() throws {
        guard let path = pendingSaveAsLedgerPath else { return }
        var st = Darwin.stat()
        if Darwin.lstat(path, &st) != 0, errno == ENOENT || errno == ENOTDIR {
            // A missing checkpoint (or non-directory ancestor) needs no recovery.
            // Never treat an existing unreadable file or directory as absent.
            pendingSaveAsLedgerRestoreFailed = false
            return
        }
        do {
            let json: String
            do {
                json = try String(contentsOfFile: path, encoding: .utf8)
            } catch CocoaError.fileReadNoSuchFile {
                // A missing checkpoint needs no recovery. Never treat an unreadable file as absent.
                pendingSaveAsLedgerRestoreFailed = false
                return
            }
            try appDriver.restorePendingSaveAsLedgerJson(ledgerJson: json)
            let sources = Self.extractPendingSaveAsSources(fromLedgerJson: json)
            pendingToolbarSaveAsSourceViewIds.formUnion(sources.viewIds)
            hasPendingNewViewSaveAs = hasPendingNewViewSaveAs || sources.hasNewViewEntry
            pendingSaveAsLedgerRestoreFailed = false
        } catch {
            throw UiError(
                code: .failedPrecondition,
                message: "Failed to restore pending Save-As ledger at \(path): \(error.localizedDescription)"
            )
        }
    }

    /// Export, replace, sync and confirm in one MainActor turn. Every editor
    /// shares this app ledger, so no older export may overtake another write.
    private func writeSaveAsLedger(path: String) throws -> String {
        if pendingSaveAsLedgerRestoreFailed {
            try restorePendingSaveAsLedger()
        }
        let json = try appDriver.exportPendingSaveAsLedgerJson()
        let file = URL(fileURLWithPath: path)
        let directory = file.deletingLastPathComponent()
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        try Data(json.utf8).write(to: file, options: .atomic)
        // The atomic rename protects readers. Sync both the new contents and
        // the containing directory before permitting a network side effect.
        for (url, flags) in [(file, O_WRONLY), (directory, O_RDONLY | O_DIRECTORY)] {
            let descriptor = Darwin.open(url.path, flags)
            guard descriptor >= 0 else { throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO) }
            defer { _ = Darwin.close(descriptor) }
            guard Darwin.fsync(descriptor) == 0 else { throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO) }
        }
        return json
    }

    private func writePendingSaveAsLedger() throws {
        guard let path = pendingSaveAsLedgerPath else { return }
        do {
            _ = try writeSaveAsLedger(path: path)
        } catch {
            throw UiError(code: .internal, message: "Failed to persist pending Save-As ledger: \(error.localizedDescription)")
        }
    }

    @discardableResult
    func persistPendingSaveAsLedger() -> Bool {
        do {
            try writePendingSaveAsLedger()
            return true
        } catch {
            recordError(error)
            return false
        }
    }

    /// Only a prepared command has a token. A write refusal consumes that
    /// attempt without granting permission to send or minting another ID.
    func confirmPreparedSaveAs(_ driver: any UiViewEditorDriver) throws -> String? {
        guard let checkpoint = try driver.saveAsCheckpoint() else { return nil }
        do {
            guard !isClosed, closeTask == nil, !isAuthorizationRevoked, permissionsInitialized, !isReadOnlyEnforced else {
                throw UiError(code: .permissionDenied, message: "Save As permission is unavailable")
            }
            guard let path = pendingSaveAsLedgerPath else {
                throw UiError(code: .failedPrecondition, message: "Save As needs a durable ledger location")
            }
            let json = try writeSaveAsLedger(path: path)
            guard try driver.confirmSaveAsCheckpoint(token: checkpoint.token, committedLedgerJson: json) else {
                throw UiError(code: .failedPrecondition, message: "Save As checkpoint expired")
            }
            return checkpoint.commandId
        } catch {
            _ = try? driver.confirmSaveAsCheckpoint(token: checkpoint.token, committedLedgerJson: nil)
            throw UiError(code: .failedPrecondition,
                          message: "Save As was not dispatched. Could not confirm its ledger: \(error.localizedDescription)")
        }
    }

    // MARK: - Initial Snapshot Bootstrap & Core Stream Loops

    private func bootstrapInitialSnapshots() {
        if let env = try? workspaceDriver.snapshot() {
            applyWorkspaceEnvelope(env)
        }
        if let env = try? actionCenterDriver.snapshot() {
            applyActionCenterEnvelope(env)
        }
        if let env = try? connectionDriver.snapshot() {
            applyConnectionEnvelope(env)
        }
        if let env = try? thumbnailsDriver.snapshot() {
            applyThumbnailEnvelope(env)
        }
        _ = refreshTargetStatus()
    }

    private func startCoreStreams() {
        let wsStates = workspaceDriver.states()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await envelope in wsStates {
                    guard let self, !Task.isCancelled else { break }
                    self.applyWorkspaceEnvelope(envelope)
                }
            } catch {}
        })

        let wsFacts = workspaceDriver.facts()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await fact in wsFacts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleWorkspaceFact(fact)
                }
            } catch {}
        })

        let acStates = actionCenterDriver.states()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await envelope in acStates {
                    guard let self, !Task.isCancelled else { break }
                    self.applyActionCenterEnvelope(envelope)
                }
            } catch {}
        })

        let acFacts = actionCenterDriver.facts()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await fact in acFacts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleActionCenterFact(fact)
                }
            } catch {}
        })

        let connStates = connectionDriver.states()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await envelope in connStates {
                    guard let self, !Task.isCancelled else { break }
                    self.applyConnectionEnvelope(envelope)
                }
            } catch {}
        })

        let connFacts = connectionDriver.facts()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await fact in connFacts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleConnectionFact(fact)
                }
            } catch {}
        })

        startThumbnailStreams()
    }

    private func startThumbnailStreams() {
        thumbnailStreams.forEach { $0.cancel() }
        // Subscribe before reading ownership so work issued during the read
        // remains visible, even when the fact stream has no initial event.
        let states = thumbnailsDriver.states()
        let facts = thumbnailsDriver.facts()
        let stateTask = Task { @MainActor [weak self] in
            guard !Task.isCancelled else { return }
            await self?.reconcileThumbnails()
            do {
                for try await envelope in states {
                    guard let self, !Task.isCancelled else { break }
                    self.applyThumbnailEnvelope(envelope)
                }
            } catch {}
        }
        let factTask = Task { @MainActor [weak self] in
            do {
                for try await fact in facts {
                    guard let self, !Task.isCancelled else { break }
                    self.handleThumbnailFact(fact)
                }
            } catch {}
        }
        thumbnailStreams = [stateTask, factTask]
    }

    // MARK: - Envelope Application (Stale Revision/Generation Guard)

    private func applyWorkspaceEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard workspaceWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(WorkspaceSnapshot.self, from: envelope.json) else {
            return
        }
        let previous = workspaceSnapshot
        workspaceSnapshot = decoded
        do {
            pendingWorkspaceWork = try UiJson.decode(WorkspaceDirectives.self, from: envelope.json).pendingWork
            startWorkspaceWork()
        } catch { recordError(error) }
        retireRemovedPanes(from: previous, to: decoded)
        for observer in workspaceObservers.values {
            observer(decoded)
        }
    }

    private func applyActionCenterEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard actionCenterWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(ActionCenterSnapshot.self, from: envelope.json) else {
            return
        }
        actionCenterSnapshot = decoded
        if let journal = commandJournalDriver {
            let wsId = workspaceSnapshot?.workspaceId ?? launchConfiguration?.workspaceId ?? "default"
            _ = try? journal.syncFromActionSnapshotJson(workspaceId: wsId, snapshotJson: envelope.json)
        }
        for observer in actionCenterObservers.values {
            observer(decoded)
        }
    }

    private func applyConnectionEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard connectionWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(ConnectionSnapshot.self, from: envelope.json) else {
            return
        }
        let previousPhase = connectionSnapshot?.phase
        connectionSnapshot = decoded
        if decoded.phase == .connected {
            isAuthorizationRevoked = false
        }
        for observer in connectionObservers.values {
            observer(decoded)
        }
        if permissionsInitialized && decoded.phase == .connected && previousPhase != .connected {
            Task { @MainActor [weak self] in
                guard let self, self.connectionSnapshot?.phase == .connected else { return }
                await self.reconcileConnectedActions()
                if self.connectionSnapshot?.phase == .connected && self.hasAnyPendingSaveAsSources {
                    await self.reconcileAllPendingSaveAs()
                }
            }
        }
        if decoded.phase == .unauthorized && !isAuthorizationRevoked {
            let reason = decoded.lastError?.message ?? "Authorization revoked"
            Task { @MainActor [weak self] in
                await self?.handleAuthorizationRevoked(reason: reason)
            }
        }
    }

    private func applyThumbnailEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard thumbnailWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(ThumbnailWindowSnapshot.self, from: envelope.json) else {
            return
        }
        if isAuthorizationRevoked {
            // Drain ReleaseLease / EvictCacheEntry directives without caching or publishing protected thumbnails.
            thumbnailSnapshot = nil
            let drainWork = decoded.pendingWork.filter { pending in
                switch pending.work {
                case .releaseLease, .evictCacheEntry: return true
                case .decodeThumbnail: return false
                }
            }
            let drainIds = Set(drainWork.map(\.identity))
            revokedThumbnailPendingWork = drainIds
            for (identity, task) in activeThumbnailTasks where !drainIds.contains(identity) && deliveredThumbnailReplies[identity] == nil {
                task.cancel()
            }
            for pending in drainWork {
                enqueueThumbnailWork(pending)
            }
            return
        }
        thumbnailSnapshot = decoded
        let outstanding = Set(decoded.pendingWork.map(\.identity))
        for (identity, task) in activeThumbnailTasks where !outstanding.contains(identity) && deliveredThumbnailReplies[identity] == nil {
            task.cancel()
        }
        reconcileThumbnailImages(decoded)
        for pending in decoded.pendingWork {
            enqueueThumbnailWork(pending)
        }
        for observer in thumbnailObservers.values {
            observer(decoded)
        }
    }

    // MARK: - Observer Registration API

    @discardableResult
    func observeWorkspace(_ handler: @escaping (WorkspaceSnapshot) -> Void) -> UUID {
        let token = UUID()
        workspaceObservers[token] = handler
        if let snapshot = workspaceSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeWorkspaceObserver(_ token: UUID) {
        workspaceObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeActionCenter(_ handler: @escaping (ActionCenterSnapshot) -> Void) -> UUID {
        let token = UUID()
        actionCenterObservers[token] = handler
        if let snapshot = actionCenterSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeActionCenterObserver(_ token: UUID) {
        actionCenterObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeConnection(_ handler: @escaping (ConnectionSnapshot) -> Void) -> UUID {
        let token = UUID()
        connectionObservers[token] = handler
        if let snapshot = connectionSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeConnectionObserver(_ token: UUID) {
        connectionObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeThumbnails(_ handler: @escaping (ThumbnailWindowSnapshot) -> Void) -> UUID {
        let token = UUID()
        thumbnailObservers[token] = handler
        if let snapshot = thumbnailSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeThumbnailObserver(_ token: UUID) {
        thumbnailObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeThumbnailImage(_ handler: @escaping (ThumbnailKey, UIImage?) -> Void) -> UUID {
        let token = UUID()
        thumbnailImageObservers[token] = handler
        return token
    }

    func removeThumbnailImageObserver(_ token: UUID) {
        thumbnailImageObservers.removeValue(forKey: token)
    }

    func decodedThumbnail(for key: ThumbnailKey) -> UIImage? {
        decodedThumbnails[key]
    }

    @discardableResult
    func observeManagement(_ handler: @escaping (ManagementSnapshot) -> Void) -> UUID {
        let token = UUID()
        managementObservers[token] = handler
        if let snapshot = managementSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeManagementObserver(_ token: UUID) {
        managementObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeManagementCleared(_ handler: @escaping () -> Void) -> UUID {
        let token = UUID()
        managementClearedObservers[token] = handler
        return token
    }

    func removeManagementClearedObserver(_ token: UUID) {
        managementClearedObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeTargetStatus(_ handler: @escaping (TargetStatusSnapshot) -> Void) -> UUID {
        let token = UUID()
        targetStatusObservers[token] = handler
        if let status = targetStatus {
            handler(status)
        }
        return token
    }

    func removeTargetStatusObserver(_ token: UUID) {
        targetStatusObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeViewActionRequested(_ handler: @escaping (ViewActionRequestedFact) -> Void) -> UUID {
        let token = UUID()
        viewActionRequestedObservers[token] = handler
        return token
    }

    func removeViewActionRequestedObserver(_ token: UUID) {
        viewActionRequestedObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeViewActionFailed(sessionId: String, _ handler: @escaping (ViewActionFailedFact) -> Void) -> UUID {
        let token = UUID()
        viewActionFailedObservers[sessionId, default: [:]][token] = handler
        return token
    }

    func removeViewActionFailedObserver(sessionId: String, token: UUID) {
        viewActionFailedObservers[sessionId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeViewRerandomized(_ handler: @escaping (ViewReRandomizedFact) -> Void) -> UUID {
        let token = UUID()
        viewRerandomizedObservers[token] = handler
        return token
    }

    func removeViewRerandomizedObserver(_ token: UUID) {
        viewRerandomizedObservers.removeValue(forKey: token)
    }

    @discardableResult
    func registerActiveViewEditorInvalidator(_ invalidator: @escaping @MainActor () async -> Void) -> UUID {
        let token = UUID()
        activeViewEditorInvalidators[token] = invalidator
        return token
    }

    func unregisterActiveViewEditorInvalidator(_ token: UUID) {
        activeViewEditorInvalidators.removeValue(forKey: token)
    }

    @discardableResult
    func observeViewsCatalog(_ handler: @escaping (ViewListEnvelope) -> Void) -> UUID {
        let token = UUID()
        viewsCatalogObservers[token] = handler
        handler(viewsCatalog)
        return token
    }

    func removeViewsCatalogObserver(_ token: UUID) {
        viewsCatalogObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeConflict(_ handler: @escaping (ConflictRequiresReloadFact) -> Void) -> UUID {
        let token = UUID()
        conflictObservers[token] = handler
        return token
    }

    func removeConflictObserver(_ token: UUID) {
        conflictObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeAuthRevoked(_ handler: @escaping (String) -> Void) -> UUID {
        let token = UUID()
        authRevokedObservers[token] = handler
        return token
    }

    func removeAuthRevokedObserver(_ token: UUID) {
        authRevokedObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeView(sessionId: String, _ handler: @escaping (ViewSnapshot) -> Void) -> UUID {
        let token = UUID()
        viewObservers[sessionId, default: [:]][token] = handler
        if let snapshot = viewSnapshots[sessionId] {
            handler(snapshot)
        }
        return token
    }

    func removeViewObserver(sessionId: String, token: UUID) {
        viewObservers[sessionId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeInspector(paneId: String, _ handler: @escaping (InspectorSnapshot) -> Void) -> UUID {
        let token = UUID()
        inspectorObservers[paneId, default: [:]][token] = handler
        if let snapshot = inspectorSnapshots[paneId] {
            handler(snapshot)
        }
        return token
    }

    func removeInspectorObserver(paneId: String, token: UUID) {
        inspectorObservers[paneId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeInspectorWriteRejected(paneId: String, _ handler: @escaping (String, String) -> Void) -> UUID {
        let token = UUID()
        inspectorWriteRejectedObservers[paneId, default: [:]][token] = handler
        return token
    }

    func removeInspectorWriteRejectedObserver(paneId: String, token: UUID) {
        inspectorWriteRejectedObservers[paneId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeMediaStage(paneId: String, _ handler: @escaping (MediaStageSnapshot) -> Void) -> UUID {
        let token = UUID()
        mediaStageObservers[paneId, default: [:]][token] = handler
        if let snapshot = mediaStageSnapshots[paneId] {
            handler(snapshot)
        }
        return token
    }

    func removeMediaStageObserver(paneId: String, token: UUID) {
        mediaStageObservers[paneId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeMediaWork(paneId: String, _ handler: @escaping (PendingMediaStageWork) -> Void) -> UUID {
        let token = UUID()
        mediaWorkObservers[paneId, default: [:]][token] = handler
        return token
    }

    func removeMediaWorkObserver(paneId: String, token: UUID) {
        mediaWorkObservers[paneId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeMediaTaskCancelled(paneId: String, _ handler: @escaping (UInt64) -> Void) -> UUID {
        let token = UUID()
        mediaCancelObservers[paneId, default: [:]][token] = handler
        return token
    }

    func removeMediaTaskCancelledObserver(paneId: String, token: UUID) {
        mediaCancelObservers[paneId]?.removeValue(forKey: token)
    }

    // MARK: - Media Participant Registry & Dynamic Tab Resolution

    func registerMediaParticipant(_ participant: any MediaStageDrainParticipant) {
        mediaParticipants[participant.mediaPaneId] = WeakMediaParticipant(participant)
    }

    func unregisterMediaParticipant(paneId: String) {
        mediaParticipants.removeValue(forKey: paneId)
    }

    /// Strongly retains a retiring media participant BEFORE its view controller is removed from the hierarchy (3A-P0-2).
    func retainMediaParticipantForRetirement(paneId: String, participant: (any MediaStageDrainParticipant)? = nil) {
        if let participant {
            retiringMediaParticipants[paneId] = participant
        } else if let current = mediaParticipants[paneId]?.value {
            retiringMediaParticipants[paneId] = current
        }
    }

    /// Resolves the live owning tab ID for a pane across reparenting/reorganization (3A-P1-7).
    func currentTabId(forPaneId paneId: String) -> String? {
        workspaceSnapshot?.tabs.values.first(where: { $0.root.findPane(paneId) != nil })?.tabId
    }

    func clearAudioEventLog() {
        audioEventLog.removeAll()
    }

    // MARK: - Device-Local List Column Preferences Persistence via Rust Storage Port (Sink 9b)

    private func listColumnPrefsScopeKey(forViewId viewId: String) -> String {
        let wsId = workspaceSnapshot?.workspaceId ?? launchConfiguration?.workspaceId ?? "default"
        return "\(wsId).\(viewId)"
    }

    func saveListColumnPreferences(from snapshot: ViewSnapshot, forViewId viewId: String) {
        // Search has its own transient columns. Never overwrite the underlying view.
        guard !snapshot.search.isActive else { return }
        let prefs = ListColumnPreferences(columns: snapshot.listColumns.visibleColumns)
        guard !prefs.columns.isEmpty, let json = try? UiJson.encode(prefs) else { return }
        let scopeKey = listColumnPrefsScopeKey(forViewId: viewId)
        try? appDriver.saveListColumnPreferencesJson(viewKey: scopeKey, prefsJson: json)
    }

    func loadListColumnPreferences(forViewId viewId: String) -> ListColumnPreferences? {
        let scopeKey = listColumnPrefsScopeKey(forViewId: viewId)
        guard let json = try? appDriver.loadListColumnPreferencesJson(viewKey: scopeKey) else {
            return nil
        }
        return try? UiJson.decode(ListColumnPreferences.self, from: json)
    }

    // MARK: - Rust Coordinator Entrypoints (Sinks 1–5)

    /// Reconciles Rust coordinator child pane groups against the active workspace topology (Sink 1).
    @discardableResult
    func reconcileCoordinatorPanes() async -> PaneReconcileSummary? {
        guard let coordinator = coordinatorDriver, !isClosed, !isAuthorizationRevoked else { return nil }
        guard let json = try? await coordinator.reconcilePanesJson() else { return nil }
        return try? UiJson.decode(PaneReconcileSummary.self, from: json)
    }

    /// Routes `View -> Workspace -> MediaStage` sequence opening inside Rust `TroveUiCoordinator` (Sink 2).
    @discardableResult
    func openMediaFromViewViaCoordinator(
        tabId: String,
        viewPaneId: String,
        target: MediaOpenTarget
    ) async -> String? {
        guard let coordinator = coordinatorDriver, !isClosed, !isAuthorizationRevoked,
              let targetJson = try? UiJson.encode(target)
        else { return nil }
        return try? await coordinator.openMediaFromViewJson(
            tabId: tabId,
            viewPaneId: viewPaneId,
            targetJson: targetJson
        )
    }

    /// Resolves authoritative Work rating OCC context from Rust `TroveUiCoordinator` across hydrated panes (Sink 3).
    func resolveWorkRatingContext(workId: String) -> WorkRatingContext? {
        guard let coordinator = coordinatorDriver,
              let json = try? coordinator.resolveWorkRatingContextJson(workId: workId)
        else { return nil }
        return try? UiJson.decode(WorkRatingContext.self, from: json)
    }

    /// Reports a single pane's visible thumbnail index range directly to Rust `TroveUiCoordinator` (Sink 5).
    func reportPaneThumbnailRangeViaCoordinator(
        paneId: String,
        visibleStart: UInt32,
        visibleEnd: UInt32,
        prefetchPad: UInt32,
        derivationKind: ThumbnailDerivationKind = .imagePreview,
        pixelTier: ThumbnailPixelTier = .medium
    ) async {
        guard let coordinator = coordinatorDriver, !isClosed, !isAuthorizationRevoked,
              let kindJson = try? UiJson.encode(derivationKind),
              let tierJson = try? UiJson.encode(pixelTier)
        else { return }
        try? await coordinator.reportPaneThumbnailRange(
            paneId: paneId,
            visibleStart: visibleStart,
            visibleEnd: visibleEnd,
            prefetchPad: prefetchPad,
            derivationKindJson: kindJson,
            pixelTierJson: tierJson
        )
    }

    func registerPendingBatchWorkIds(runCommandId: String, workIds: [String]) {
        let key = runCommandId.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !key.isEmpty, !workIds.isEmpty else { return }
        registerPendingBatchContext(BatchViewOpenContext(runCommandId: key, workIds: workIds))
    }

    func registerPendingBatchContext(_ context: BatchViewOpenContext) {
        let key = context.runCommandId.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !key.isEmpty, !context.workIds.isEmpty else { return }
        pendingBatchContextsByRunId[key] = context
    }

    /// Registers an explicit Rust view source for a pending media open (e.g. from Inspector member tap)
    /// so `open_media_in_pane` resolves the full Rust multi-member sequence anchored at `target` (B03).
    func registerPendingMediaOpenSource(
        sessionId: String,
        queryGeneration: UInt64,
        target: MediaOpenTarget,
        memberIndex: UInt32? = nil
    ) {
        let seqKey = "\(target.rowId)|\(target.fileId)|\(target.expectedHash)"
        pendingMediaOpenSourcesByKey[seqKey] = PendingMediaOpenSource(
            sessionId: sessionId,
            queryGeneration: queryGeneration,
            target: target,
            memberIndex: memberIndex
        )
    }

    func hasPendingMediaOpen(for binding: MediaPaneBinding) -> Bool {
        matchPendingMediaOpenKey(for: binding) != nil
    }

    private func matchPendingMediaOpenKey(for binding: MediaPaneBinding) -> String? {
        let exactKey = "\(binding.rowId)|\(binding.fileId)|\(binding.expectedHash)"
        if pendingMediaOpenSourcesByKey[exactKey] != nil {
            return exactKey
        }
        // P1-5: Fallback match by canonical `(workId, fileId, expectedHash)` or `(fileId, expectedHash)`
        // so Inspector member opens NEVER lose their continuous Rust view sequence if `rowId` differs!
        if let workId = binding.workId,
           let match = pendingMediaOpenSourcesByKey.first(where: {
               $0.value.target.workId == workId
                   && $0.value.target.fileId == binding.fileId
                   && $0.value.target.expectedHash == binding.expectedHash
           })
        {
            return match.key
        }
        return pendingMediaOpenSourcesByKey.first(where: {
            $0.value.target.fileId == binding.fileId && $0.value.target.expectedHash == binding.expectedHash
        })?.key
    }

    private func consumePendingMediaOpenSource(for binding: MediaPaneBinding) -> PendingMediaOpenSource? {
        guard let key = matchPendingMediaOpenKey(for: binding) else { return nil }
        return pendingMediaOpenSourcesByKey.removeValue(forKey: key)
    }

    func hasOpenedSequence(for paneId: String) -> Bool {
        sequenceOpenedPaneIds.contains(paneId)
    }

    // MARK: - Session Acquisition (Per-Pane View / Inspector / MediaStage)

    @discardableResult
    func ensureViewSession(
        sessionId: String,
        viewId: String,
        specJson: String? = nil,
        contextJson: String? = nil
    ) async throws -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        if let existing = viewSnapshots[sessionId] {
            return existing
        }
        if viewDrivers[sessionId] != nil {
            return viewSnapshots[sessionId]
        }
        // P1-8: Coalesce concurrent opens for the same `sessionId` (e.g. `cloneViewSession` + `ViewPaneViewController.viewDidLoad`).
        if let inFlight = inFlightViewOpens[sessionId] {
            return try await inFlight.value
        }

        let openTask = Task<ViewSnapshot?, Error> { @MainActor [weak self] in
            guard let self, !self.isClosed, !self.isAuthorizationRevoked else { return nil }
            if viewId.hasPrefix("batch:") {
                let runId = String(viewId.dropFirst("batch:".count)).trimmingCharacters(in: .whitespacesAndNewlines)
                if let batchCtx = self.pendingBatchContextsByRunId[runId], !batchCtx.workIds.isEmpty {
                    return try await self.openBatchViewSessionCore(sessionId: sessionId, context: batchCtx)
                }
            }
            let effectiveContextJson: String?
            if let contextJson {
                effectiveContextJson = contextJson
            } else if let savedPrefs = self.loadListColumnPreferences(forViewId: viewId) {
                let payload = ViewOpenContextPayload(listColumnPrefs: savedPrefs)
                effectiveContextJson = try? UiJson.encode(payload)
            } else {
                effectiveContextJson = nil
            }

            let driver: any UiViewDriver
            let openedWithContext: Bool
            if let effectiveContextJson {
                driver = try await self.appDriver.openViewWithContextDriver(
                    sessionId: sessionId,
                    viewId: viewId,
                    specJson: specJson,
                    contextJson: effectiveContextJson
                )
                openedWithContext = true
            } else {
                driver = try await self.appDriver.openViewDriver(
                    sessionId: sessionId,
                    viewId: viewId,
                    specJson: specJson
                )
                openedWithContext = false
            }

            guard !self.isClosed, !self.isAuthorizationRevoked, !Task.isCancelled else {
                _ = try? await driver.close()
                return nil
            }

            self.attachViewDriver(sessionId: sessionId, driver: driver)

            // 3A-P1-1: Immediately request initial page when opening without context restoration.
            if !openedWithContext, self.viewSnapshots[sessionId]?.phase == .idle {
                _ = await self.dispatchView(sessionId: sessionId, .requestPage(direction: .initial))
            }
            return self.viewSnapshots[sessionId]
        }
        inFlightViewOpens[sessionId] = openTask
        defer { inFlightViewOpens.removeValue(forKey: sessionId) }
        return try await openTask.value
    }

    /// Restores active search query, results, selection, and collapsed-to-pill input state on a cloned or
    /// restored `ViewSession` so split-pane search never resets to default unfiltered rows (B01/B08).
    func restoreSearchContextIfNeeded(
        sessionId: String,
        searchQuery: String,
        selection: String? = nil,
        anchor: ViewAnchor? = nil
    ) async {
        let trimmed = searchQuery.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty, !isClosed, !isAuthorizationRevoked else { return }
        guard viewDrivers[sessionId] != nil else { return }
        if let snap = viewSnapshots[sessionId],
           snap.search.isActive,
           snap.search.queryText == searchQuery
        {
            if snap.search.inputExpanded {
                _ = await dispatchView(sessionId: sessionId, .collapseSearchInput)
            }
            return
        }
        _ = await dispatchView(sessionId: sessionId, .enterSearch)
        // UpdateSearchText already starts the Rust query. SubmitSearch would restart it.
        _ = await dispatchView(sessionId: sessionId, .updateSearchText(text: searchQuery))
        _ = await dispatchView(sessionId: sessionId, .collapseSearchInput)
        if let selection {
            _ = await dispatchView(sessionId: sessionId, .select(rowId: selection))
        }
        if let anchorRowId = anchor?.rowId {
            _ = await dispatchView(
                sessionId: sessionId,
                .setVisible(firstVisibleRowId: anchorRowId, visibleRowIds: [anchorRowId])
            )
        }
    }

    /// Opens a real Rust-backed Works ViewSession strictly scoped to authorized imported batch work IDs (D06).
    @discardableResult
    func openBatchViewSession(
        sessionId: String,
        runCommandId: String,
        workIds: [String]
    ) async throws -> ViewSnapshot? {
        try await openBatchViewSession(
            sessionId: sessionId,
            context: BatchViewOpenContext(runCommandId: runCommandId, workIds: workIds)
        )
    }

    /// Opens a live D06 batch result view carrying `workIds`, exact `batchMemberIds`, and `pendingSyncFileIds`.
    @discardableResult
    func openBatchViewSession(
        sessionId: String,
        context: BatchViewOpenContext
    ) async throws -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        if let inFlight = inFlightViewOpens[sessionId] {
            return try await inFlight.value
        }
        let openTask = Task<ViewSnapshot?, Error> { @MainActor [weak self] in
            guard let self else { return nil }
            return try await self.openBatchViewSessionCore(sessionId: sessionId, context: context)
        }
        inFlightViewOpens[sessionId] = openTask
        defer { inFlightViewOpens.removeValue(forKey: sessionId) }
        return try await openTask.value
    }

    private func openBatchViewSessionCore(
        sessionId: String,
        context: BatchViewOpenContext
    ) async throws -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        if let existingDriver = viewDrivers.removeValue(forKey: sessionId) {
            viewTasks.removeValue(forKey: sessionId)?.forEach { $0.cancel() }
            viewSnapshots.removeValue(forKey: sessionId)
            viewWatermarks.removeValue(forKey: sessionId)
            _ = try? await existingDriver.close()
        }
        let driver = try await appDriver.openBatchViewWithContextDriver(
            sessionId: sessionId,
            runCommandId: context.runCommandId,
            workIds: context.workIds,
            batchMemberIds: context.batchMemberIds,
            pendingSyncFileIds: context.pendingSyncFileIds
        )
        guard !isClosed, !isAuthorizationRevoked, !Task.isCancelled else {
            _ = try? await driver.close()
            return nil
        }
        attachViewDriver(sessionId: sessionId, driver: driver)
        if viewSnapshots[sessionId]?.phase == .idle {
            _ = await dispatchView(sessionId: sessionId, .requestPage(direction: .initial))
        }
        return viewSnapshots[sessionId]
    }

    private func attachViewDriver(sessionId: String, driver: any UiViewDriver) {
        // P1-8: If an older driver somehow occupied `sessionId`, cancel its stream tasks and close it cleanly!
        if let oldDriver = viewDrivers.removeValue(forKey: sessionId) {
            viewTasks.removeValue(forKey: sessionId)?.forEach { $0.cancel() }
            viewWatermarks.removeValue(forKey: sessionId)
            viewSnapshots.removeValue(forKey: sessionId)
            Task { @MainActor in
                _ = try? await oldDriver.close()
            }
        }
        viewDrivers[sessionId] = driver
        if let initial = try? driver.snapshot() {
            applyViewEnvelope(sessionId: sessionId, envelope: initial)
        }
        let frames = driver.rowUpdates()
        let stateTask = Task { @MainActor [weak self] in
            var cursor = UiRowCursor<ViewSnapshot>()
            do {
                for try await frame in frames {
                    guard let self, !Task.isCancelled, !self.isClosed, !self.isAuthorizationRevoked,
                          self.viewDrivers[sessionId] === driver else { break }
                    do {
                        if let update = try cursor.receive(frame, reload: { try driver.snapshot() }) {
                            self.applyViewEnvelope(sessionId: sessionId, envelope: update.envelope, decoded: update.model)
                        }
                    } catch {
                        self.recordError(error)
                    }
                }
            } catch {
                if !Task.isCancelled { self?.recordError(error) }
            }
        }
        let facts = driver.facts()
        let factTask = Task { @MainActor [weak self] in
            do {
                for try await fact in facts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleViewFact(sessionId: sessionId, fact: fact)
                }
            } catch {}
        }
        viewTasks[sessionId] = [stateTask, factTask]
    }

    /// Propagates a newly saved `ViewSpec` to every open `ViewSession` showing `viewId` (3B-P1-11).
    func propagateSavedViewDefinition(viewId: String, spec: ViewSpec) async {
        let matchingSessions = viewSnapshots.compactMap { sessionId, snapshot in
            snapshot.viewId == viewId ? sessionId : nil
        }
        for sessionId in matchingSessions {
            _ = await dispatchView(sessionId: sessionId, .saveDefinition(spec: spec))
        }
    }

    @discardableResult
    func ensureInspectorSession(paneId: String) throws -> InspectorSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        if let existing = inspectorSnapshots[paneId] {
            return existing
        }
        if inspectorDrivers[paneId] == nil {
            let driver = try appDriver.openInspectorDriver()
            inspectorDrivers[paneId] = driver
            if let initial = try? driver.snapshot() {
                applyInspectorEnvelope(paneId: paneId, envelope: initial)
            }
            let states = driver.states()
            let stateTask = Task { @MainActor [weak self] in
                do {
                    for try await envelope in states {
                        guard let self, !Task.isCancelled else { break }
                        self.applyInspectorEnvelope(paneId: paneId, envelope: envelope)
                    }
                } catch {}
            }
            inspectorTasks[paneId] = stateTask
        }
        return inspectorSnapshots[paneId]
    }

    func beginSearchExit(sessionId: String) {
        pendingSearchExits.insert(sessionId)
    }

    func keyboardRatingInspector(paneId: String) -> InspectorSnapshot? {
        guard let workspace = workspaceSnapshot, workspace.activeFixedEntry == nil,
              workspace.focusedPaneId == paneId,
              let sessionId = workspace.activeTab?.root.findPane(paneId)?.viewState?.sessionId,
              !pendingSearchExits.contains(sessionId),
              let selected = viewSnapshots[sessionId]?.selectedInspectorTarget,
              let inspector = inspectorSnapshots[paneId], inspector.canRate,
              let target = inspector.target, let workId = inspector.resolvedWorkId,
              target.rowId == selected.rowId, target.itemId == selected.itemId,
              target.fileId == selected.fileId, target.expectedHash == selected.expectedHash,
              target.expectedSize == selected.expectedSize,
              selected.bindingId == nil || selected.bindingId == target.bindingId,
              selected.workId == nil || selected.workId == workId,
              target.workId == nil || target.workId == workId else { return nil }
        return inspector
    }

    /// Single Rust-owned rating write path for BOTH Inspector UI controls AND player-focused `1`-`5`/`0` keys (3A-P0-7 & 3A-P1-9).
    func requestInspectorRating(
        paneId: String,
        stars: UInt8?,
        activeFilterMayExclude: Bool = false,
        keyboardTarget: InspectorSnapshot? = nil
    ) async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        guard let snap = inspectorSnapshots[paneId], snap.canRate else { return }
        let actionKey = stars == nil ? "work.clearRating" : "work.rate"
        var paramsObj: [String: JSONValue] = [
            "active_filter_may_exclude": .bool(activeFilterMayExclude),
        ]
        if let keyboardTarget {
            guard keyboardTarget == keyboardRatingInspector(paneId: paneId),
                  let workId = keyboardTarget.resolvedWorkId, let rowId = keyboardTarget.target?.rowId else { return }
            // Rust echoes params on the prepared fact, even if a different selection won the race.
            paramsObj["keyboard_work_id"] = .string(workId)
            paramsObj["keyboard_row_id"] = .string(rowId)
            let binding = keyboardTarget.resolvedBindingId ?? keyboardTarget.target?.bindingId
            paramsObj["keyboard_binding_id"] = binding.map(JSONValue.string) ?? .null
        }
        if let stars {
            paramsObj["stars"] = .uint(UInt64(stars))
        }
        _ = await dispatchInspector(
            paneId: paneId,
            .prepareWriteAction(actionKey: actionKey, params: .object(paramsObj))
        )
    }

    @discardableResult
    func ensureMediaStageSession(paneId: String) throws -> MediaStageSnapshot? {
        if let existing = mediaStageSnapshots[paneId] {
            return existing
        }
        if mediaStageDrivers[paneId] == nil {
            let driver = try appDriver.openMediaStageDriver(paneId: paneId)
            mediaStageDrivers[paneId] = driver
            if let initial = try? driver.snapshot() {
                applyMediaStageEnvelope(paneId: paneId, envelope: initial)
            }
            let states = driver.states()
            let stateTask = Task { @MainActor [weak self] in
                do {
                    for try await envelope in states {
                        guard let self, !Task.isCancelled, self.mediaStageDrivers[paneId] === driver else { return }
                        self.applyMediaStageEnvelope(paneId: paneId, envelope: envelope)
                    }
                    self?.mediaStreamEnded(paneId, driver: driver, error: nil)
                } catch {
                    self?.mediaStreamEnded(paneId, driver: driver, error: error)
                }
            }
            let facts = driver.facts()
            let factTask = Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled, self.mediaStageDrivers[paneId] === driver else { return }
                        self.handleMediaStageFact(paneId: paneId, fact: fact)
                    }
                } catch {
                    // Facts are hints. The authoritative pending list remains
                    // available from the state stream even if hints stop.
                    if let self, !Task.isCancelled, self.mediaStageDrivers[paneId] === driver {
                        self.recordError(error)
                    }
                }
            }
            mediaStageTasks[paneId] = [stateTask, factTask]
        }
        return mediaStageSnapshots[paneId]
    }

    func imageStage(for paneId: String) -> TroveUiMediaStage? {
        guard !disableImagePrefetchForTesting, !isAuthorizationRevoked else { return nil }
        return mediaStageDrivers[paneId] as? TroveUiMediaStage
    }

    private func discardAdjacentImages() {
        for case let stage as TroveUiMediaStage in mediaStageDrivers.values {
            stage.discardAdjacentImage()
        }
    }

    func activeMediaHandle(for paneId: String) -> TroveLibraryMedia? {
        mediaStageDrivers[paneId]?.activeMedia()
    }

    func hasMediaStageDriver(paneId: String) -> Bool {
        mediaStageDrivers[paneId] != nil
    }

    func viewSnapshot(for sessionId: String) -> ViewSnapshot? {
        viewSnapshots[sessionId]
    }

    func inspectorSnapshot(for paneId: String) -> InspectorSnapshot? {
        inspectorSnapshots[paneId]
    }

    func mediaStageSnapshot(for paneId: String) -> MediaStageSnapshot? {
        mediaStageSnapshots[paneId]
    }

    private func applyViewEnvelope(
        sessionId: String, envelope: UiSnapshotEnvelope, decoded supplied: ViewSnapshot? = nil
    ) {
        // In-flight dispatch replies can outlive their cancelled stream and its watermark.
        guard !isAuthorizationRevoked else { return }
        var watermark = viewWatermarks[sessionId] ?? EnvelopeWatermark()
        guard watermark.shouldAcceptRows(envelope),
              let decoded = supplied ?? (try? UiJson.decode(ViewSnapshot.self, from: envelope.json))
        else { return }
        viewWatermarks[sessionId] = watermark
        let previous = viewSnapshots.updateValue(decoded, forKey: sessionId)
        if pendingSearchExits.contains(sessionId), !decoded.search.isActive, !decoded.search.inputExpanded {
            if decoded.phase != .loading {
                pendingSearchExits.remove(sessionId)
                restoreInspectorSelection(from: decoded)
            } else if previous?.search.isActive == true || previous?.search.inputExpanded == true {
                restoreInspectorSelection(from: decoded)
            }
        }
        // A query can receive a typed library closure before the connection stream does.
        // Relay it to Rust. Only the returned connection snapshot drives the badges.
        if case let .error(error) = decoded.phase, error.code == .closed, onReconnectLocalService != nil {
            Task { @MainActor [weak self] in
                guard let self, self.closeTask == nil, !self.isAuthorizationRevoked,
                      self.connectionSnapshot?.phase == .connected,
                      self.connectionSnapshot?.closed == false,
                      self.viewSnapshots[sessionId]?.phase == decoded.phase else { return }
                _ = await self.dispatchConnection(.disconnect(reason: "Library session closed. Reconnect in Connection Settings."))
            }
        }
        for observer in viewObservers[sessionId, default: [:]].values {
            observer(decoded)
        }
    }

    private func restoreInspectorSelection(from snapshot: ViewSnapshot) {
        guard let tabs = workspaceSnapshot?.tabs.values else { return }
        let sessionId = snapshot.sessionId
        let generation = snapshot.generation
        let selection = snapshot.selection
        let target = snapshot.selectedInspectorTarget
        for tab in tabs {
            guard let pane = tab.root.collectPanes().first(where: { $0.viewState?.sessionId == sessionId }) else { continue }
            let paneId = pane.paneId
            let tabId = tab.tabId
            Task { @MainActor [weak self] in
                guard let self, !self.isClosed, !self.isAuthorizationRevoked,
                      self.workspaceSnapshot?.tabs[tabId]?.root.findPane(paneId)?.viewState?.sessionId == sessionId,
                      let current = self.viewSnapshots[sessionId], current.generation == generation,
                      !current.search.isActive, current.selection == selection,
                      current.selectedInspectorTarget == target else { return }
                guard let target else {
                    await dispatchInspector(paneId: paneId, .clear)
                    return
                }
                if inspectorSnapshots[paneId]?.target != target {
                    await dispatchInspector(paneId: paneId, .select(target: target))
                }
                guard !isClosed, !isAuthorizationRevoked,
                      let latest = viewSnapshots[sessionId], latest.generation == generation,
                      !latest.search.isActive, latest.selectedInspectorTarget == target else { return }
                await dispatchWorkspace(.singleClickRow(
                    tabId: tabId, paneId: paneId,
                    selection: PaneInspectorSelection(
                        rowId: target.rowId, itemId: target.itemId, workId: target.workId, fileId: target.fileId
                    )
                ))
            }
            return
        }
    }

    private func applyInspectorEnvelope(paneId: String, envelope: UiSnapshotEnvelope) {
        // In-flight dispatch replies can outlive their cancelled stream and its watermark.
        guard !isAuthorizationRevoked else { return }
        var watermark = inspectorWatermarks[paneId] ?? EnvelopeWatermark()
        guard watermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        inspectorWatermarks[paneId] = watermark
        guard let decoded = try? UiJson.decode(InspectorSnapshot.self, from: envelope.json) else {
            return
        }
        inspectorSnapshots[paneId] = decoded
        for observer in inspectorObservers[paneId, default: [:]].values {
            observer(decoded)
        }
    }

    private func applyMediaStageEnvelope(paneId: String, envelope: UiSnapshotEnvelope) {
        guard mediaStageDrivers[paneId] != nil else { return }
        var watermark = mediaStageWatermarks[paneId] ?? EnvelopeWatermark()
        guard watermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        mediaStageWatermarks[paneId] = watermark
        guard let decoded = try? UiJson.decode(MediaStageSnapshot.self, from: envelope.json) else {
            return
        }
        var drain = mediaDrainStates[paneId] ?? MediaDrainState()
        drain.closePhase = decoded.closePhase
        drain.hasPendingDrainWork = decoded.pendingWork.contains { $0.isNativeDrainWork }
        mediaDrainStates[paneId] = drain
        if isAuthorizationRevoked {
            // Rust can still be draining reads. Deliver cleanup without caching or publishing protected state.
            let participant = retiringMediaParticipants[paneId] ?? mediaParticipants[paneId]?.value
            participant?.receiveMediaDrainProgress(pendingWork: decoded.pendingWork.filter(\.isNativeDrainWork))
            return
        }
        mediaStageSnapshots[paneId] = decoded
        for observer in mediaStageObservers[paneId, default: [:]].values {
            observer(decoded)
        }
    }

    // MARK: - Typed Intent Dispatchers

    @discardableResult
    func dispatchWorkspace(_ intent: WorkspaceIntent) async -> WorkspaceSnapshot? {
        guard !isClosed else { return workspaceSnapshot }
        switch intent {
        case let .singleClickRow(tabId, paneId, selection):
            guard let sessionId = workspaceSnapshot?.tabs[tabId]?.root.findPane(paneId)?.viewState?.sessionId,
                  viewSnapshots[sessionId]?.selection == selection.rowId else { return workspaceSnapshot }
        case let .updateViewContext(tabId, paneId, context):
            guard let sessionId = workspaceSnapshot?.tabs[tabId]?.root.findPane(paneId)?.viewState?.sessionId,
                  let view = viewSnapshots[sessionId], view.selection == context.selection else { return workspaceSnapshot }
        default: break
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await workspaceDriver.dispatchJson(intentJson: json)
            applyWorkspaceEnvelope(envelope)
            return workspaceSnapshot
        } catch {
            recordError(error)
            return workspaceSnapshot
        }
    }

    func computeWorkspaceLayout(width: Double, height: Double, chrome: LayoutChrome? = nil) -> ComputedLayout? {
        do {
            let chromeJson = try chrome.map { try UiJson.encode($0) }
            let json = try workspaceDriver.computeLayoutJson(width: width, height: height, chromeJson: chromeJson)
            return try UiJson.decode(ComputedLayout.self, from: json)
        } catch {
            recordError(error)
            return nil
        }
    }

    @discardableResult
    func dispatchView(sessionId: String, _ intent: ViewIntent) async -> ViewSnapshot? {
        switch intent {
        case .exitSearch: beginSearchExit(sessionId: sessionId)
        case .enterSearch, .updateSearchText, .close: pendingSearchExits.remove(sessionId)
        default: break
        }
        defer {
            if case .exitSearch = intent,
               viewSnapshots[sessionId]?.phase != .loading || viewSnapshots[sessionId]?.search.isActive == true {
                pendingSearchExits.remove(sessionId)
            }
        }
        if isClosed || isAuthorizationRevoked {
            if case .close = intent {} else { return viewSnapshots[sessionId] }
        }
        guard let driver = viewDrivers[sessionId] else { return viewSnapshots[sessionId] }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchJson(intentJson: json)
            applyViewEnvelope(sessionId: sessionId, envelope: envelope)
            return viewSnapshots[sessionId]
        } catch {
            recordError(error)
            return viewSnapshots[sessionId]
        }
    }

    /// Reports List/Gallery visible rows AND pixel offset to Rust `TroveUiView.setViewportAnchor` (A03/A07).
    @discardableResult
    func setViewViewportAnchor(
        sessionId: String,
        firstVisibleRowId: String?,
        visibleRowIds: [String],
        pixelOffset: Double?
    ) async -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return viewSnapshots[sessionId] }
        guard let driver = viewDrivers[sessionId] else { return viewSnapshots[sessionId] }
        let safeOffset = pixelOffset.flatMap { $0.isFinite ? $0 : nil }
        do {
            let envelope = try await driver.setViewportAnchor(
                firstVisibleRowId: firstVisibleRowId,
                visibleRowIds: visibleRowIds,
                pixelOffset: safeOffset
            )
            applyViewEnvelope(sessionId: sessionId, envelope: envelope)
            return viewSnapshots[sessionId]
        } catch {
            recordError(error)
            return viewSnapshots[sessionId]
        }
    }

    /// Reads the most recently persisted viewport anchor `(first_visible_row_id, pixel_offset)` from Rust (A03/A07).
    func viewViewportAnchor(sessionId: String) -> ViewportAnchorState? {
        guard let driver = viewDrivers[sessionId],
              let json = try? driver.viewportAnchorJson(),
              let decoded = try? UiJson.decode(ViewportAnchorState.self, from: json)
        else { return nil }
        return decoded
    }

    /// Executes a row-level `availableActions` command directly through Rust `TroveUiApp.dispatchViewRowAction`
    /// -> `ActionCenter`, binding OCC `expected_version` and `previous_rating100` from the view snapshot (A05).
    @discardableResult
    func dispatchViewRowAction(
        sessionId: String,
        target: RowActionTarget,
        actionKey: String,
        commandId: String = UUIDv7.generate(),
        payloadJson: String? = nil
    ) async -> ActionCenterSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return actionCenterSnapshot }
        guard let driver = viewDrivers[sessionId] else {
            recordError(UiError(code: .notFound, message: "View session \(sessionId) is not active."))
            return actionCenterSnapshot
        }
        do {
            let envelope = try await appDriver.dispatchViewRowActionDriver(
                view: driver,
                target: UiRowActionTarget(
                    rowId: target.rowId, itemId: target.itemId, workId: target.workId,
                    bindingJson: try target.binding.map { try UiJson.encode($0) }
                ),
                actionKey: actionKey,
                commandId: commandId,
                payloadJson: payloadJson
            )
            applyActionCenterEnvelope(envelope)
            return actionCenterSnapshot
        } catch {
            recordError(error)
            return actionCenterSnapshot
        }
    }

    /// Executes a view toolbar/row action (e.g. `"view.rerandomize"`) via Rust `TroveUiView.runActionJson`,
    /// persisting new seeds with OCC, refreshing sibling instances, and enforcing read-only ceilings (G02/E05).
    @discardableResult
    func runViewAction(
        sessionId: String,
        actionKey: String,
        target: RowActionTarget? = nil,
        commandId: String = UUIDv7.generate(),
        payloadJson: String? = nil
    ) async -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return viewSnapshots[sessionId] }
        guard let driver = viewDrivers[sessionId] else { return viewSnapshots[sessionId] }
        do {
            if let target {
                pendingRowActions[commandId] = (sessionId, target, payloadJson)
            }
            let envelope = try await driver.runActionJson(
                actionKey: actionKey,
                rowId: target?.rowId,
                commandId: commandId,
                payloadJson: payloadJson
            )
            applyViewEnvelope(sessionId: sessionId, envelope: envelope)
            return viewSnapshots[sessionId]
        } catch {
            pendingRowActions.removeValue(forKey: commandId)
            recordError(error)
            return viewSnapshots[sessionId]
        }
    }

    /// Reloads the authoritative persisted view definition (`spec` + OCC `definition_version`) from Rust
    /// via `resolveViewReferenceJson`, refreshes the view catalog, pushes `DefinitionVersionedRefreshed`
    /// into the active `TroveUiView` session, and triggers `.applyRefresh` (G02/G03 / P1-8).
    @discardableResult
    func reloadViewDefinition(sessionId: String, viewId: String) async -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = viewDrivers[sessionId] else {
            recordError(UiError(code: .notFound, message: "View session \(sessionId) is not active."))
            return nil
        }
        do {
            let resolvedJson = try await appDriver.resolveViewReferenceJson(viewRef: viewId)
            let resolved = try UiJson.decode(ResolvedViewReference.self, from: resolvedJson)
            await reloadViewsCatalog()
            let refreshDefIntent = ViewIntent.definitionVersionedRefreshed(
                viewId: resolved.viewId,
                spec: resolved.spec,
                rerandomizedScope: nil,
                definitionVersion: resolved.definitionVersion
            )
            let env1 = try await driver.dispatchJson(intentJson: try UiJson.encode(refreshDefIntent))
            applyViewEnvelope(sessionId: sessionId, envelope: env1)
            let env2 = try await driver.dispatchJson(intentJson: try UiJson.encode(ViewIntent.applyRefresh))
            applyViewEnvelope(sessionId: sessionId, envelope: env2)
            return viewSnapshots[sessionId]
        } catch {
            recordError(error)
            return nil
        }
    }

    /// Saves a copy of an existing view as a brand-new `trove:view` ID via Rust `ViewEditorSession.saveAs`
    /// backed by the shared `PendingSaveAsLedger` (A05 / F03).
    /// On timeout, preserves the original `command_id` atomically in the library-scoped ledger file so
    /// subsequent Save-As retries, editor reopens, reconnects, or controller restarts reconcile the EXACT
    /// original `command_id` and create strictly ONE view!
    @discardableResult
    func saveViewAsNew(
        sourceViewId: String,
        newName: String,
        preferredLayout: ViewLayout? = nil
    ) async -> ViewRecord? {
        let trimmedName = newName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard closeTask == nil, !trimmedName.isEmpty, !isClosed, !isAuthorizationRevoked else { return nil }
        pendingEditorOperations += 1
        defer { finishEditorOperation() }
        if isReadOnlyEnforced {
            recordError(UiError(code: .permissionDenied, message: "Cannot save a new view while read-only ceiling is active."))
            return nil
        }
        let openableSourceId = Self.openableViewReference(fromLedgerSourceKey: sourceViewId)
        do {
            let driver = try await openViewEditorDriver(existingViewId: openableSourceId, canPublishMounts: false)
            let hasPendingBeforeDispatch = Self.editorHasPendingSaveAs(driver)
            let result = await runSaveAsOrReconcile(
                driver: driver,
                sourceViewId: openableSourceId,
                newName: trimmedName,
                reconcileExisting: hasPendingBeforeDispatch,
                preferredLayout: preferredLayout
            )
            return result
        } catch {
            recordError(error)
            return nil
        }
    }

    /// Reconciles an unresolved Save-As for `sourceViewId` (or `nil` for a new-view editor) using the
    /// preserved `PendingSaveAsLedger` `command_id` (F03 / P0-1 / P1-3).
    @discardableResult
    func reconcilePendingSaveAs(
        sourceViewId: String?,
        preferredLayout: ViewLayout? = nil
    ) async -> ViewRecord? {
        guard closeTask == nil, !isClosed, !isAuthorizationRevoked else { return nil }
        pendingEditorOperations += 1
        defer { finishEditorOperation() }
        // P0-1: Never replay any mutating Save-As reconciliation before permissions initialize or while read-only!
        guard permissionsInitialized, !isReadOnlyEnforced else { return nil }
        let openableSourceId = sourceViewId.map { Self.openableViewReference(fromLedgerSourceKey: $0) }
        do {
            let driver = try await openViewEditorDriver(existingViewId: openableSourceId, canPublishMounts: false)
            guard Self.editorHasPendingSaveAs(driver) else {
                _ = try? await driver.close()
                if let openableSourceId {
                    pendingToolbarSaveAsSourceViewIds.remove(openableSourceId)
                } else {
                    hasPendingNewViewSaveAs = false
                }
                _ = persistPendingSaveAsLedger()
                return nil
            }
            return await runSaveAsOrReconcile(
                driver: driver,
                sourceViewId: openableSourceId,
                newName: nil,
                reconcileExisting: true,
                preferredLayout: preferredLayout
            )
        } catch {
            recordError(error)
            return nil
        }
    }

    /// Reconciles all pending toolbar Save-As entries tracked across timeout/reconnect (F03 / P0-1).
    func reconcileAllPendingSaveAs() async {
        guard !isClosed, !isAuthorizationRevoked, !isReconcilingPendingSaveAs else { return }
        guard permissionsInitialized, !isReadOnlyEnforced else { return }
        let sources = Array(pendingToolbarSaveAsSourceViewIds)
        let includeNewView = hasPendingNewViewSaveAs
        guard !sources.isEmpty || includeNewView else { return }
        isReconcilingPendingSaveAs = true
        defer { isReconcilingPendingSaveAs = false }
        for sourceId in sources {
            guard !isClosed, !isAuthorizationRevoked, !isReadOnlyEnforced else { break }
            _ = await reconcilePendingSaveAs(sourceViewId: sourceId)
        }
        if includeNewView, !isClosed, !isAuthorizationRevoked, !isReadOnlyEnforced {
            _ = await reconcilePendingSaveAs(sourceViewId: nil)
        }
    }

    private static func editorHasPendingSaveAs(_ driver: any UiViewEditorDriver) -> Bool {
        if let pendingJson = try? driver.pendingSaveAsJson(),
           !pendingJson.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        {
            return true
        }
        if let env = try? driver.snapshot(),
           let snap = try? UiJson.decode(ViewEditorSnapshot.self, from: env.json),
           snap.pendingSaveAs != nil
        {
            return true
        }
        return false
    }

    private enum SaveAsWaitOutcome: Sendable {
        case saved(ViewRecord)
        case blocked(String)
        case failed(UiError)
        case cancelled
        case timedOut
    }

    private func markPendingSaveAsSource(_ sourceViewId: String?) {
        if let sourceViewId {
            pendingToolbarSaveAsSourceViewIds.insert(sourceViewId)
        } else {
            hasPendingNewViewSaveAs = true
        }
    }

    private func clearPendingSaveAsSource(_ sourceViewId: String?) {
        if let sourceViewId {
            pendingToolbarSaveAsSourceViewIds.remove(sourceViewId)
        } else {
            hasPendingNewViewSaveAs = false
        }
    }

    private func finalizeSavedAsViewRecord(
        _ record: ViewRecord,
        sourceViewId: String?,
        preferredLayout: ViewLayout?
    ) async -> ViewRecord {
        clearPendingSaveAsSource(sourceViewId)
        _ = persistPendingSaveAsLedger()
        await reloadViewsCatalog()
        let newTabId = "tab-saveas-\(record.itemId)-\(UUIDv7.generate().prefix(8))"
        _ = await dispatchWorkspace(.addViewTab(
            tabId: newTabId,
            viewId: record.itemId,
            title: record.spec.name,
            layout: preferredLayout ?? record.spec.presentation.layout,
            select: true
        ))
        return record
    }

    private func runSaveAsOrReconcile(
        driver: any UiViewEditorDriver,
        sourceViewId: String?,
        newName: String?,
        reconcileExisting: Bool,
        preferredLayout: ViewLayout?
    ) async -> ViewRecord? {
        // Subscribe before preparation. Buffered outcomes are consumed only
        // after the issuing command ID is known and its ledger is durable.
        let factsStream = driver.facts()
        let statesStream = driver.states()
        let commandId: String?
        do {
            let env: UiSnapshotEnvelope
            if reconcileExisting {
                env = try await driver.reconcilePendingSaveAs()
            } else {
                let json = try UiJson.encode(ViewEditorIntent.saveAs(newName: newName ?? "View Copy"))
                env = try await driver.dispatchJson(intentJson: json)
            }
            commandId = try confirmPreparedSaveAs(driver)
            if let snap = try? UiJson.decode(ViewEditorSnapshot.self, from: env.json),
               case let .error(err) = snap.phase {
                throw err
            }
        } catch {
            if Self.editorHasPendingSaveAs(driver) { markPendingSaveAsSource(sourceViewId) }
            _ = try? await driver.close()
            recordError(error)
            return nil
        }

        let factTask = Task<SaveAsWaitOutcome, Never> {
            do {
                for try await fact in factsStream {
                    guard let decoded = try? UiJson.decode(ViewEditorFactEvent.self, from: fact.json) else {
                        continue
                    }
                    switch decoded {
                    case let .savedAsNewView(id, itemId, record, _) where id == commandId && itemId == record.itemId:
                        return .saved(record)
                    case let .validationBlocked(errors):
                        return .blocked(errors.joined(separator: "; "))
                    case .cancelled:
                        return .cancelled
                    default:
                        continue
                    }
                }
            } catch {}
            return .cancelled
        }

        // P1-4: Observe `ViewEditorSnapshot.phase == .error` immediately so deterministic `SaveFailed`
        // NEVER hangs for 5s and gets misclassified as a timeout!
        let stateErrorTask = Task<SaveAsWaitOutcome?, Never> {
            do {
                for try await envelope in statesStream {
                    guard let snap = try? UiJson.decode(ViewEditorSnapshot.self, from: envelope.json) else { continue }
                    if let receipt = snap.savedAsReceipt, receipt.commandId == commandId {
                        return .saved(receipt.record)
                    }
                    if case let .error(err) = snap.phase { return .failed(err) }
                }
            } catch {}
            return nil
        }

        let timeoutDuration = toolbarSaveAsTimeout
        let outcome: SaveAsWaitOutcome = await withTaskGroup(of: SaveAsWaitOutcome?.self) { group in
            group.addTask { await factTask.value }
            group.addTask { await stateErrorTask.value }
            group.addTask {
                try? await Task.sleep(for: timeoutDuration)
                return .timedOut
            }
            var resolved: SaveAsWaitOutcome = .timedOut
            while let next = await group.next() {
                if let value = next {
                    resolved = value
                    break
                }
            }
            factTask.cancel()
            stateErrorTask.cancel()
            group.cancelAll()
            return resolved
        }

        // P1-4: Inspect live editor snapshot + pending ledger BEFORE closing so a last-millisecond
        // `SavedAs` commit or deterministic `.error` is NEVER misclassified as a timeout!
        let snapshotBeforeClose: ViewEditorSnapshot? = (try? driver.snapshot())
            .flatMap { try? UiJson.decode(ViewEditorSnapshot.self, from: $0.json) }
        let pendingBeforeClose = Self.editorHasPendingSaveAs(driver)

        // Explicitly close the editor BEFORE exporting the ledger so Rust's `retain_on_close`
        // atomically commits any unresolved Save-As `command_id` into `SaveAsLedgerStore`!
        _ = try? await driver.close()

        if let receipt = snapshotBeforeClose?.savedAsReceipt, receipt.commandId == commandId {
            return await finalizeSavedAsViewRecord(
                receipt.record, sourceViewId: sourceViewId, preferredLayout: preferredLayout
            )
        }

        switch outcome {
        case let .saved(record):
            return await finalizeSavedAsViewRecord(
                record,
                sourceViewId: sourceViewId,
                preferredLayout: preferredLayout
            )

        case let .blocked(message):
            clearPendingSaveAsSource(sourceViewId)
            _ = persistPendingSaveAsLedger()
            recordError(UiError(code: .invalidArgument, message: message))
            return nil

        case let .failed(err):
            if pendingBeforeClose {
                markPendingSaveAsSource(sourceViewId)
            } else {
                clearPendingSaveAsSource(sourceViewId)
            }
            _ = persistPendingSaveAsLedger()
            recordError(err)
            return nil

        case .timedOut:
            // P1-4: Check whether Save-As actually failed deterministically or committed right as timeout fired!
            if case let .error(err) = snapshotBeforeClose?.phase {
                if pendingBeforeClose {
                    markPendingSaveAsSource(sourceViewId)
                } else {
                    clearPendingSaveAsSource(sourceViewId)
                }
                _ = persistPendingSaveAsLedger()
                recordError(err)
                return nil
            }
            if !pendingBeforeClose {
                clearPendingSaveAsSource(sourceViewId)
                _ = persistPendingSaveAsLedger()
                recordError(UiError(code: .outcomeUnknown, message: "Save As ended without a matching command receipt."))
                return nil
            }
            // Preserve the exact pending `command_id` in the ledger for reconnect/retry reconciliation (F03)!
            markPendingSaveAsSource(sourceViewId)
            let persistedOk = persistPendingSaveAsLedger()
            if persistedOk {
                recordError(UiError(
                    code: .deadlineExceeded,
                    message: "Save As timed out — pending command preserved for reconciliation."
                ))
            } else {
                recordError(UiError(
                    code: .internal,
                    message: "Save As timed out and failed to persist pending Save-As ledger to disk."
                ))
            }
            return nil

        case .cancelled:
            if pendingBeforeClose {
                markPendingSaveAsSource(sourceViewId)
            }
            _ = persistPendingSaveAsLedger()
            return nil
        }
    }

    @discardableResult
    func dispatchInspector(paneId: String, _ intent: InspectorIntent) async -> InspectorSnapshot? {
        if isClosed || isAuthorizationRevoked {
            if case .clear = intent {} else if case .close = intent {} else { return inspectorSnapshots[paneId] }
        }
        if case let .select(target) = intent {
            guard let tabId = currentTabId(forPaneId: paneId),
                  let pane = workspaceSnapshot?.tabs[tabId]?.root.findPane(paneId) else { return nil }
            if let sessionId = pane.viewState?.sessionId,
               viewSnapshots[sessionId]?.selection != target.rowId { return inspectorSnapshots[paneId] }
        }
        let driver: any UiInspectorDriver
        if let existing = inspectorDrivers[paneId] {
            driver = existing
        } else {
            do {
                _ = try ensureInspectorSession(paneId: paneId)
                guard let opened = inspectorDrivers[paneId] else { return nil }
                driver = opened
            } catch {
                recordError(error)
                return nil
            }
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchJson(intentJson: json)
            guard inspectorDrivers[paneId] === driver else { return inspectorSnapshots[paneId] }
            applyInspectorEnvelope(paneId: paneId, envelope: envelope)
            if case let .prepareWriteAction(actionKey, _) = intent {
                try await applyPreparedInspectorWrite(paneId: paneId, actionKey: actionKey, decisionJson: envelope.decisionJson)
            }
            return inspectorSnapshots[paneId]
        } catch {
            recordError(error)
            return inspectorSnapshots[paneId]
        }
    }

    @discardableResult
    func dispatchAction(_ intent: ActionIntent) async -> ActionCenterSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return actionCenterSnapshot }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await actionCenterDriver.dispatchJson(intentJson: json)
            applyActionCenterEnvelope(envelope)
            return actionCenterSnapshot
        } catch {
            recordError(error)
            return actionCenterSnapshot
        }
    }

    @discardableResult
    func dispatchMediaStage(paneId: String, _ intent: MediaStageIntent) async -> MediaStageSnapshot? {
        if isClosed || isAuthorizationRevoked {
            if case .close = intent {} else { return mediaStageSnapshots[paneId] }
        }
        let driver: any UiMediaStageDriver
        if let existing = mediaStageDrivers[paneId] {
            driver = existing
        } else {
            do {
                _ = try ensureMediaStageSession(paneId: paneId)
                guard let opened = mediaStageDrivers[paneId] else { return nil }
                driver = opened
            } catch {
                recordError(error)
                return nil
            }
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchJson(intentJson: json)
            applyMediaStageEnvelope(paneId: paneId, envelope: envelope)
            return mediaStageSnapshots[paneId]
        } catch {
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    /// Arms a pending restored pause position on Rust `TroveUiMediaStage` so transient `0` cannot clobber it (B05).
    @discardableResult
    func armMediaStageRestorePosition(paneId: String, positionMs: UInt64) async -> MediaStageSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return mediaStageSnapshots[paneId] }
        let driver: any UiMediaStageDriver
        if let existing = mediaStageDrivers[paneId] {
            driver = existing
        } else {
            do {
                _ = try ensureMediaStageSession(paneId: paneId)
                guard let opened = mediaStageDrivers[paneId] else { return nil }
                driver = opened
            } catch {
                recordError(error)
                return nil
            }
        }
        do {
            let envelope = try await driver.armRestorePosition(positionMs: positionMs)
            applyMediaStageEnvelope(paneId: paneId, envelope: envelope)
            return mediaStageSnapshots[paneId]
        } catch {
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    /// Confirms that real playback reached/settled at the restored position for `mediaGeneration` (B05 / P1-5).
    @discardableResult
    func notifyMediaStageRestorePositionSettled(
        paneId: String,
        mediaGeneration: UInt64,
        positionMs: UInt64
    ) async -> MediaStageSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return mediaStageSnapshots[paneId] }
        guard let driver = mediaStageDrivers[paneId] else { return mediaStageSnapshots[paneId] }
        do {
            let envelope = try await driver.restorePositionSettled(
                mediaGeneration: mediaGeneration,
                positionMs: positionMs
            )
            applyMediaStageEnvelope(paneId: paneId, envelope: envelope)
            return mediaStageSnapshots[paneId]
        } catch {
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    @discardableResult
    func completeMediaStageWork(paneId: String, task: HostTask, reply: MediaStageReply) async -> MediaStageSnapshot? {
        guard let driver = mediaStageDrivers[paneId] else { return mediaStageSnapshots[paneId] }
        if case .backendClosed = reply {
            mediaDrainStates[paneId, default: MediaDrainState()].backendCloseSubmitted = true
        }
        do {
            let json = try submittedMediaReplies[task] ?? UiJson.encode(reply)
            submittedMediaReplies[task] = json
            let result = try await driver.submit(task, json: json)
            if mediaStageDrivers[paneId] === driver {
                applyMediaStageEnvelope(paneId: paneId, envelope: result.state.snapshot)
            }
            if result.disposition != .retired {
                _ = try driver.acknowledgeWork(task: task.native)
            }
            submittedMediaReplies.removeValue(forKey: task)
            return mediaStageSnapshots[paneId]
        } catch {
            if (try? driver.workDisposition(task: task.native)) == .retired {
                submittedMediaReplies.removeValue(forKey: task)
                return mediaStageSnapshots[paneId]
            }
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    func shouldExecuteMediaWork(paneId: String, task: HostTask) async -> Bool {
        guard let driver = mediaStageDrivers[paneId] else { return false }
        do {
            if let json = submittedMediaReplies[task] {
                let result = try await driver.submit(task, json: json)
                if mediaStageDrivers[paneId] === driver {
                    applyMediaStageEnvelope(paneId: paneId, envelope: result.state.snapshot)
                }
                if result.disposition != .retired { _ = try driver.acknowledgeWork(task: task.native) }
                submittedMediaReplies.removeValue(forKey: task)
                return false
            }
            return try driver.workDisposition(task: task.native) == .outstanding
        } catch {
            if (try? driver.workDisposition(task: task.native)) == .retired {
                submittedMediaReplies.removeValue(forKey: task)
                return false
            }
            recordError(error)
            return false
        }
    }

    func pendingMediaStageWork(paneId: String) -> [PendingMediaStageWork] {
        guard let driver = mediaStageDrivers[paneId],
              let json = try? driver.pendingWorkJson(),
              let list = try? UiJson.decode([PendingMediaStageWork].self, from: json)
        else {
            return mediaStageSnapshots[paneId]?.pendingWork ?? []
        }
        return list
    }

    /// Binds a live media stage driver to the active workspace tab so Rust automatically bridges
    /// media-kind transitions (`image` <-> `video`) and pause positions into `WorkspaceSession` (B04/B05).
    func bindMediaStageToWorkspace(
        paneId: String,
        tabId: String,
        activateAudioOnTransition: Bool = true
    ) {
        guard !isClosed, !isAuthorizationRevoked, !tabId.isEmpty else { return }
        if mediaStageDrivers[paneId] == nil {
            _ = try? ensureMediaStageSession(paneId: paneId)
        }
        guard let stageDriver = mediaStageDrivers[paneId] else { return }
        try? stageDriver.bindWorkspaceDriver(
            workspace: workspaceDriver,
            tabId: tabId,
            activateAudioOnTransition: activateAudioOnTransition
        )
    }

    func unbindMediaStageFromWorkspace(paneId: String) {
        mediaStageDrivers[paneId]?.unbindWorkspace()
    }

    /// Synchronizes full media stage state (`binding`, `media_kind`, `position_ms`, `is_playing`,
    /// `activate_audio`) into `WorkspaceSession` via Rust `syncToWorkspace` / `updateMediaStageState` (B04/B05).
    @discardableResult
    func syncMediaStageToWorkspace(
        paneId: String,
        tabId: String,
        activateAudio: Bool
    ) async -> WorkspaceSnapshot? {
        guard !isClosed, !isAuthorizationRevoked, !tabId.isEmpty else { return workspaceSnapshot }
        guard let stageDriver = mediaStageDrivers[paneId] else { return workspaceSnapshot }
        do {
            if let env = try await stageDriver.syncToWorkspaceDriver(
                workspace: workspaceDriver,
                tabId: tabId,
                activateAudio: activateAudio
            ) {
                applyWorkspaceEnvelope(env)
                return workspaceSnapshot
            }
            if let env = try await workspaceDriver.updateMediaStageStateDriver(
                tabId: tabId,
                stage: stageDriver,
                activateAudio: activateAudio
            ) {
                applyWorkspaceEnvelope(env)
                return workspaceSnapshot
            }
            if let snap = mediaStageSnapshots[paneId], let target = snap.currentTarget {
                return await dispatchWorkspace(.updateMediaStageState(
                    tabId: tabId,
                    paneId: paneId,
                    binding: target.asPaneBinding,
                    mediaKind: target.mediaKind,
                    positionMs: snap.positionMs,
                    isPlaying: snap.playbackState == .playing,
                    activateAudio: activateAudio
                ))
            }
        } catch {
            recordError(error)
        }
        return workspaceSnapshot
    }

    /// Opens a full Rust-backed multi-member continuous media sequence from `sessionId` into `paneId` (B03).
    @discardableResult
    func openMediaSequenceFromView(
        paneId: String,
        tabId: String,
        sourceSessionId: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32? = nil
    ) async -> MediaStageSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return mediaStageSnapshots[paneId] }
        _ = try? ensureMediaStageSession(paneId: paneId)
        guard let stageDriver = mediaStageDrivers[paneId],
              let viewDriver = viewDrivers[sourceSessionId]
        else {
            return mediaStageSnapshots[paneId]
        }
        sequenceOpenedPaneIds.insert(paneId)
        bindMediaStageToWorkspace(paneId: paneId, tabId: tabId, activateAudioOnTransition: true)
        do {
            let env = try await appDriver.openMediaSequenceFromViewDriver(
                stage: stageDriver,
                view: viewDriver,
                anchorRowId: anchorRowId,
                anchorMemberIndex: anchorMemberIndex,
                anchorFileId: anchorFileId,
                pageLimit: pageLimit
            )
            applyMediaStageEnvelope(paneId: paneId, envelope: env)
            return mediaStageSnapshots[paneId]
        } catch {
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    @discardableResult
    func dispatchThumbnails(_ intent: ThumbnailIntent) async -> ThumbnailWindowSnapshot? {
        guard !isClosed else { return thumbnailSnapshot }
        if isAuthorizationRevoked {
            switch intent {
            case let .setViewport(_, _, visible, prefetch) where visible.isEmpty && prefetch.isEmpty:
                break
            case .close:
                break
            default:
                return thumbnailSnapshot
            }
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await thumbnailsDriver.dispatchJson(intentJson: json)
            applyThumbnailEnvelope(envelope)
            return thumbnailSnapshot
        } catch {
            recordError(error)
            return thumbnailSnapshot
        }
    }

    /// Reports a single gallery pane's visible + prefetch slice directly to Rust `ThumbnailWindowSession`
    /// via `SetPaneViewport`; Rust performs deterministic multi-pane aggregation (Sink 5).
    func updateGalleryThumbnailViewport(
        paneId: String,
        visible: [ThumbnailRequest],
        prefetch: [ThumbnailRequest]
    ) async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        aggregatedThumbnailGeneration &+= 1
        _ = await dispatchThumbnails(.setPaneViewport(
            paneId: paneId,
            generation: aggregatedThumbnailGeneration,
            visible: visible,
            prefetch: prefetch
        ))
    }

    /// Removes a closed or hidden gallery pane's slice from Rust `ThumbnailWindowSession` (Sink 5).
    func clearGalleryThumbnailViewport(paneId: String) async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        _ = await dispatchThumbnails(.removePaneViewport(paneId: paneId))
    }

    private func handleThumbnailFact(_ fact: UiFactEvent) {
        guard fact.kind == "delivery_gap" || fact.kind.hasPrefix("work.") else { return }
        // A delayed work event can outlive its task. The live projection is authoritative.
        do {
            applyThumbnailEnvelope(try thumbnailsDriver.snapshot())
        } catch {
            if !isClosed { recordError(error) }
        }
        if fact.kind == "delivery_gap", closeTask == nil {
            if isAuthorizationRevoked {
                Task { @MainActor [weak self] in await self?.reconcileThumbnails() }
            } else {
                startThumbnailStreams()
            }
        }
    }

    private func reconcileThumbnails() async {
        do {
            let state = try await thumbnailsDriver.reconcileWork()
            guard !Task.isCancelled else { return }
            applyThumbnailEnvelope(state.snapshot)
            var undelivered = Set(deliveredThumbnailReplies.keys)
            var readyToAck: [(HostTask, UiTaskRef)] = []
            for task in state.unacknowledged {
                let identity = HostTask(sessionId: task.sessionId, generation: task.generation, taskId: task.taskId)
                undelivered.remove(identity)
                guard activeThumbnailTasks[identity] == nil else { continue }
                do {
                    // A local task may have acknowledged this receipt during the read.
                    guard try thumbnailsDriver.workDisposition(task: task) == .accepted else { continue }
                    guard deliveredThumbnailReplies[identity] != nil else {
                        throw UiError(code: .outcomeUnknown, message: "Thumbnail ownership requires reconciliation")
                    }
                    if let staged = stagedThumbnails.removeValue(forKey: identity) {
                        adoptThumbnail(staged)
                    }
                    readyToAck.append((identity, task))
                } catch {
                    // Preserve this receipt without blocking unrelated release acknowledgements.
                    if !isClosed { recordError(error) }
                }
            }
            if !readyToAck.isEmpty {
                do {
                    _ = try thumbnailsDriver.acknowledgeWorkBatch(tasks: readyToAck.map(\.1))
                    for (identity, _) in readyToAck {
                        deliveredThumbnailReplies.removeValue(forKey: identity)
                    }
                } catch {
                    if !isClosed { recordError(error) }
                }
            }
            for identity in undelivered where activeThumbnailTasks[identity] == nil {
                guard !Task.isCancelled else { return }
                await submitThumbnailResult(identity)
            }
        } catch {
            if !isClosed { recordError(error) }
        }
    }

    private func enqueueThumbnailWork(_ pending: PendingThumbnailWork) {
        let identity = pending.identity
        guard activeThumbnailTasks[identity] == nil else { return }
        let task = Task { @MainActor [weak self] in
            guard let self else { return }
            defer { activeThumbnailTasks.removeValue(forKey: identity) }
            if deliveredThumbnailReplies[identity] != nil {
                await submitThumbnailResult(identity)
                return
            }
            let stillPending = isAuthorizationRevoked
                ? revokedThumbnailPendingWork.contains(identity)
                : (thumbnailSnapshot?.pendingWork.contains(where: { $0.identity == identity }) == true)
            guard stillPending else { return }
            switch pending.work {
            case let .decodeThumbnail(_, generation, _, request):
                guard !isAuthorizationRevoked else { return }
                await executeDecodeThumbnail(identity, generation: generation, request: request)
            case let .releaseLease(leaseId, key):
                // A release may overtake the response to Decoded. Retire the exact lease
                // in both maps before confirming. A replacement at the same key survives.
                stagedThumbnails = stagedThumbnails.filter { $0.value.leaseId != leaseId }
                adoptedThumbnails.removeValue(forKey: leaseId)
                if visibleLeaseByKey[key] == leaseId {
                    removeVisibleThumbnail(key)
                }
                await completeThumbnailWork(identity, reply: .leaseReleased(leaseId: leaseId))
            case let .evictCacheEntry(key):
                if thumbnailSnapshot?.readyLeases.contains(where: { $0.key == key }) != true {
                    removeVisibleThumbnail(key)
                }
                await completeThumbnailWork(identity, reply: .cacheEvicted(key: key))
            }
        }
        activeThumbnailTasks[identity] = task
    }

    private func removeVisibleThumbnail(_ key: ThumbnailKey) {
        visibleLeaseByKey.removeValue(forKey: key)
        guard decodedThumbnails.removeValue(forKey: key) != nil else { return }
        for observer in thumbnailImageObservers.values { observer(key, nil) }
    }

    private func adoptThumbnail(_ staged: StagedThumbnail) {
        guard !isClosed, !isAuthorizationRevoked else { return }
        adoptedThumbnails[staged.leaseId] = staged
        if let live = thumbnailSnapshot { reconcileThumbnailImages(live) }
    }

    private func reconcileThumbnailImages(_ live: ThumbnailWindowSnapshot) {
        let wanted = Set(live.visibleKeys + live.prefetchKeys)
        var ready: [ThumbnailKey: StagedThumbnail] = [:]
        for lease in live.readyLeases where wanted.contains(lease.key) {
            guard let image = adoptedThumbnails[lease.leaseId],
                  image.key == lease.key, image.generation == lease.generation else { continue }
            ready[lease.key] = image
        }
        for (key, leaseId) in Array(visibleLeaseByKey) where ready[key]?.leaseId != leaseId {
            removeVisibleThumbnail(key)
        }
        for (key, image) in ready where visibleLeaseByKey[key] != image.leaseId {
            visibleLeaseByKey[key] = image.leaseId
            decodedThumbnails[key] = image.image
            for observer in thumbnailImageObservers.values { observer(key, image.image) }
        }
    }

    private func executeDecodeThumbnail(_ identity: HostTask, generation: UInt64, request: ThumbnailRequest) async {
        do {
            guard !isClosed, !isAuthorizationRevoked else {
                throw UiError(code: .unauthenticated, message: "Authorization revoked")
            }
            let cgImage: CGImage
            let decodedBytes: UInt64
            if let customDecoder = thumbnailDecoder {
                (cgImage, decodedBytes) = try await customDecoder(request)
            } else if let library {
                (cgImage, decodedBytes) = try await decodeLibraryThumbnail(library: library, request: request)
            } else {
                throw UiError(code: .unavailable, message: "No library attached for thumbnail decode")
            }
            guard !Task.isCancelled, !isClosed, !isAuthorizationRevoked else {
                throw UiError(code: .cancelled, message: "Thumbnail request withdrawn")
            }
            let leaseId = UUID().uuidString
            stagedThumbnails[identity] = StagedThumbnail(
                leaseId: leaseId, key: request.key, generation: generation,
                image: UIImage(cgImage: cgImage, scale: 1, orientation: .up)
            )
            await completeThumbnailWork(
                identity,
                reply: .decoded(key: request.key, generation: generation, leaseId: leaseId,
                                decodedBytes: decodedBytes, cacheBytes: decodedBytes)
            )
        } catch {
            let failure = (error as? UiError) ?? UiError(code: .internal, message: error.localizedDescription)
            await completeThumbnailWork(identity, reply: .decodeFailed(key: request.key, generation: generation, error: failure))
        }
    }

    private func completeThumbnailWork(_ identity: HostTask, reply: ThumbnailReply) async {
        deliveredThumbnailReplies[identity] = reply
        await submitThumbnailResult(identity)
    }

    private func submitThumbnailResult(_ identity: HostTask) async {
        guard let reply = deliveredThumbnailReplies[identity] else { return }
        do {
            let replyJson = try UiJson.encode(reply)
            let result: UiWorkResult
            do {
                result = try await thumbnailsDriver.completeAndAcknowledgeWorkJson(task: identity.native, replyJson: replyJson)
            } catch {
                result = try await thumbnailsDriver.submit(identity, json: replyJson)
            }
            // P0-4: Validate disposition identically to `UiWorkDriver.submit` BEFORE applying
            // snapshot or mutating `stagedThumbnails` / `deliveredThumbnailReplies`, so `.busy` /
            // rejected replies are NEVER adopted and remain preserved for reconciliation retry.
            switch result.disposition {
            case .accepted, .duplicate, .retired:
                break
            case .busy:
                throw UiError(code: .resourceExhausted, message: "Too many unacknowledged work receipts")
            default:
                throw UiError(code: .failedPrecondition, message: "Host result did not match its active request")
            }
            applyThumbnailEnvelope(result.state.snapshot)
            let staged = stagedThumbnails.removeValue(forKey: identity)
            if result.disposition != .retired {
                // A newer revision may have already removed the accepted lease.
                if let latest = try? thumbnailsDriver.snapshot() { applyThumbnailEnvelope(latest) }
                if let staged { adoptThumbnail(staged) }
                if result.state.unacknowledged.contains(where: {
                    $0.sessionId == identity.sessionId
                        && $0.taskId == identity.taskId
                        && $0.generation == identity.generation
                }) {
                    _ = try thumbnailsDriver.acknowledgeWorkBatch(tasks: [identity.native])
                }
            }
            deliveredThumbnailReplies.removeValue(forKey: identity)
        } catch {
            // Keep the exact result until the owner resolves the handoff. Never decode twice.
            if let status = try? thumbnailsDriver.workDisposition(task: identity.native), status == .retired {
                stagedThumbnails.removeValue(forKey: identity)
                deliveredThumbnailReplies.removeValue(forKey: identity)
            } else {
                recordError(error)
            }
        }
    }

    private func decodeLibraryThumbnail(library: TroveLibrary, request: ThumbnailRequest) async throws -> (CGImage, UInt64) {
        let maxEdge: UInt32
        switch request.key.pixelTier {
        case .small: maxEdge = 160
        case .medium: maxEdge = 320
        case .large: maxEdge = 640
        }
        let openTarget = LibraryMediaOpenTarget(
            itemId: request.fileId,
            entryId: request.fileId,
            displayName: request.fileId,
            expectedHash: request.key.fileHash,
            expectedSize: request.expectedSize,
            mediaType: "image/*"
        )
        let libMedia = try await library.openMediaTarget(target: openTarget)
        do {
            let pipeline = try AppleImagePipeline(media: libMedia.media())
            do {
                try await pipeline.setView(
                    ImageViewport(width: maxEdge, height: maxEdge, zoom: 1, centerX: 0.5, centerY: 0.5)
                )
                guard let cgImage = pipeline.imageView.image?.cgImage else {
                    try? await pipeline.close()
                    try? await libMedia.close()
                    throw UiError(code: .unsupported, message: "Thumbnail decode produced no raster surface")
                }
                let bytes = UInt64(cgImage.bytesPerRow * cgImage.height)
                try? await pipeline.close()
                try? await libMedia.close()
                return (cgImage, bytes)
            } catch {
                try? await pipeline.close()
                try? await libMedia.close()
                throw error
            }
        } catch {
            try? await libMedia.close()
            throw error
        }
    }

    @discardableResult
    func dispatchConnection(_ intent: ConnectionIntent) async -> ConnectionSnapshot? {
        guard !isClosed else { return connectionSnapshot }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await connectionDriver.dispatchJson(intentJson: json)
            applyConnectionEnvelope(envelope)
            return connectionSnapshot
        } catch {
            recordError(error)
            return connectionSnapshot
        }
    }

    // MARK: - Dual-Target Status, Sync Watermarks & Authorization (E01)

    @discardableResult
    func refreshTargetStatus() -> TargetStatusSnapshot? {
        guard !isClosed else { return targetStatus }
        guard let json = try? appDriver.targetStatusJson(),
              let decoded = try? UiJson.decode(TargetStatusSnapshot.self, from: json)
        else {
            return targetStatus
        }
        applyTargetStatus(decoded)
        return decoded
    }

    private func applyTargetStatus(_ status: TargetStatusSnapshot) {
        targetStatus = status
        for observer in targetStatusObservers.values {
            observer(status)
        }
    }

    /// Connects a dedicated paired `TroveLibrary` for an independent remote sync peer using an
    /// isolated `<mediaCacheRoot>/remote-sync/<sanitizedId>` cache directory and attaches it (E01 / P1-1).
    /// Serialized per role: reuses an identical live connection without reopening, and drains/closes
    /// any previous remote sync handle BEFORE opening a replacement so `weft-file-cache` never hits `Busy`.
    @discardableResult
    func attachRemoteSyncEndpoint(
        remoteNodeId: String,
        remotePairingId: String,
        platformSock: String,
        managementSock: String?,
        workspaceId: String,
        fileGrantToken: String? = nil,
        mediaCacheRoot: String? = nil
    ) async throws -> TargetStatusSnapshot {
        try await remoteSyncAttachLock.withLock {
            guard !isClosed, !isAuthorizationRevoked else { throw UiHostError.alreadyClosed }
            let baseCacheRoot = mediaCacheRoot
                ?? launchConfiguration?.mediaCacheRoot
                ?? FileManager.default.temporaryDirectory.appendingPathComponent("TroveMediaCache").path
            let trimmedPairing = remotePairingId.trimmingCharacters(in: .whitespacesAndNewlines)
            let roleId = trimmedPairing.isEmpty ? remoteNodeId : trimmedPairing
            let role = TroveMediaCacheRole.remoteSync(identifier: roleId)
            let isolatedCacheRoot = try TroveLaunchConfiguration.ensureIsolatedMediaCacheDirectory(
                baseRoot: baseCacheRoot,
                role: role
            )
            let effectiveGrant = fileGrantToken ?? launchConfiguration?.fileGrantToken
            let key = AttachedEndpointKey(
                role: role,
                platformSock: platformSock,
                managementSock: managementSock,
                workspaceId: workspaceId,
                pairingId: remotePairingId,
                nodeId: remoteNodeId,
                token: nil,
                fileGrantToken: effectiveGrant,
                isolatedCacheRoot: isolatedCacheRoot
            )

            // P1-1: Identical endpoint already live -> reuse without reopening `weft-file-cache`!
            if attachedRemoteSyncEndpointKey == key, remoteSyncLibrary != nil {
                return refreshTargetStatus() ?? targetStatus ?? TargetStatusSnapshot()
            }

            // P1-1: Endpoint changed -> drain & close old remote sync library BEFORE opening new cache lock!
            if remoteSyncLibrary != nil || auxiliaryRemoteSyncCloser != nil {
                _ = await detachRemoteSyncLibrary()
            }

            let remoteLib: TroveLibrary
            if let connector = remoteSyncLibraryConnector {
                remoteLib = try await connector(
                    platformSock,
                    managementSock,
                    workspaceId,
                    effectiveGrant,
                    isolatedCacheRoot,
                    remotePairingId
                )
            } else {
                remoteLib = try await TroveLibrary.connectDaemon(
                    platformSock: platformSock,
                    managementSock: managementSock,
                    workspaceId: workspaceId,
                    fileGrantToken: effectiveGrant,
                    mediaCacheRoot: isolatedCacheRoot,
                    location: .pair(pairingId: remotePairingId)
                )
            }
            do {
                let status = try await attachRemoteSyncLibrary(
                    remoteNodeId: remoteNodeId,
                    remoteLibrary: remoteLib
                )
                attachedRemoteSyncEndpointKey = key
                return status
            } catch {
                _ = try? await remoteLib.close()
                throw error
            }
        }
    }

    @discardableResult
    func attachRemoteSyncLibrary(
        remoteNodeId: String,
        remoteLibrary: TroveLibrary
    ) async throws -> TargetStatusSnapshot {
        let json = try await appDriver.attachRemoteSyncLibrary(
            remoteNodeId: remoteNodeId,
            remoteLibrary: remoteLibrary
        )
        if let previous = remoteSyncLibrary, previous !== remoteLibrary {
            _ = try? await previous.close()
        }
        remoteSyncLibrary = remoteLibrary
        auxiliaryRemoteSyncCloser = remoteLibrary
        let decoded = try UiJson.decode(TargetStatusSnapshot.self, from: json)
        applyTargetStatus(decoded)
        // P1-3: Re-verify connection state when remote sync attaches/recovers after disconnect!
        if connectionSnapshot?.phase != .connected {
            _ = await dispatchConnection(.connect)
        }
        return decoded
    }

    /// Registers an auxiliary closeable library handle for tests verifying P1-10 shutdown error propagation.
    func registerAuxiliaryCloseableLibrariesForTesting(
        remoteSync: (any CloseableLibraryHandle)? = nil,
        managementPaired: (any CloseableLibraryHandle)? = nil
    ) {
        if let remoteSync {
            auxiliaryRemoteSyncCloser = remoteSync
        }
        if let managementPaired {
            auxiliaryManagementPairedCloser = managementPaired
        }
    }

    @discardableResult
    func detachRemoteSyncLibrary() async -> TargetStatusSnapshot? {
        do {
            let json = try await appDriver.detachRemoteSyncLibrary()
            remoteSyncLibrary = nil
            attachedRemoteSyncEndpointKey = nil
            if let closer = auxiliaryRemoteSyncCloser {
                auxiliaryRemoteSyncCloser = nil
                let outcome = try await closer.closeAuxiliaryLibrary()
                if let err = outcome.firstError {
                    recordError(UiError(code: .internal, message: "Remote sync library close error: \(err)"))
                }
            }
            let decoded = try UiJson.decode(TargetStatusSnapshot.self, from: json)
            applyTargetStatus(decoded)
            return decoded
        } catch {
            recordError(error)
            return targetStatus
        }
    }

    @discardableResult
    func setManagementAuthorization(
        localManagement: Bool,
        remoteManagement: Bool,
        managementNodeId: String?
    ) async -> TargetStatusSnapshot? {
        do {
            let json = try await appDriver.setManagementAuthorization(
                localManagement: localManagement,
                remoteManagement: remoteManagement,
                managementNodeId: managementNodeId
            )
            let decoded = try UiJson.decode(TargetStatusSnapshot.self, from: json)
            applyTargetStatus(decoded)
            #if TROVE_LIBERIKA
            await bindOnlineMedia()
            #endif

            // P0-2: Immediately detach & close any live management handle that is no longer authorized!
            let mustDetach: Bool
            if !localManagement && !remoteManagement {
                mustDetach = (managementDriver != nil || auxiliaryManagementPairedCloser != nil)
            } else if attachedManagementMode == .localUnix && !localManagement {
                mustDetach = true
            } else if attachedManagementMode == .remotePaired && !remoteManagement {
                mustDetach = true
            } else {
                mustDetach = false
            }
            if mustDetach {
                await detachManagementSession()
            }
            return decoded
        } catch {
            recordError(error)
            return targetStatus
        }
    }

    @discardableResult
    func setReadOnlyCeiling(_ readOnly: Bool) async -> TargetStatusSnapshot? {
        do {
            let json = try await appDriver.setReadOnlyCeiling(readOnly: readOnly)
            let decoded = try UiJson.decode(TargetStatusSnapshot.self, from: json)
            applyTargetStatus(decoded)
            #if TROVE_LIBERIKA
            await bindOnlineMedia()
            #endif
            for (sessionId, driver) in viewDrivers {
                if let env = try? await driver.setReadOnlyCeiling(readOnly: readOnly) {
                    applyViewEnvelope(sessionId: sessionId, envelope: env)
                }
            }
            return decoded
        } catch {
            recordError(error)
            return targetStatus
        }
    }

    @discardableResult
    func setWriteAuthorization(canWriteViews: Bool) async -> TargetStatusSnapshot? {
        do {
            let json = try await appDriver.setWriteAuthorization(canWriteViews: canWriteViews)
            let decoded = try UiJson.decode(TargetStatusSnapshot.self, from: json)
            applyTargetStatus(decoded)
            #if TROVE_LIBERIKA
            await bindOnlineMedia()
            #endif
            for (sessionId, driver) in viewDrivers {
                if let env = try? await driver.setWriteAuthorization(canWriteViews: canWriteViews) {
                    applyViewEnvelope(sessionId: sessionId, envelope: env)
                }
            }
            return decoded
        } catch {
            recordError(error)
            return targetStatus
        }
    }

    /// Polls attached remote sync peer watermarks and promotes causally settled local commits to `RemoteConfirmed`.
    @discardableResult
    func pollRemoteWatermarks() async -> [String] {
        guard !isClosed, !isAuthorizationRevoked else { return [] }
        do {
            let confirmed = try await connectionDriver.pollRemoteWatermarks()
            if let env = try? connectionDriver.snapshot() {
                applyConnectionEnvelope(env)
            }
            return confirmed
        } catch {
            // Remote sync failure must NEVER block local library browsing or writes.
            return []
        }
    }

    // MARK: - Views Catalog & Wave 3B Management / View Editor Hooks

    func reloadViewsCatalog() async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        do {
            let json = try await appDriver.listViewsJson()
            let decoded = try UiJson.decode(ViewListEnvelope.self, from: json)
            viewsCatalog = decoded
            for observer in viewsCatalogObservers.values {
                observer(decoded)
            }
        } catch {
            recordError(error)
        }
    }

    /// Wave 3B handoff: attach local Unix management socket session on top of `UiAppDriver`.
    @discardableResult
    func attachManagementUnix(managementSock: String, workspaceId: String) throws -> any UiManagementDriver {
        guard !isClosed, !isAuthorizationRevoked else { throw UiHostError.managementUnavailable }
        if let status = targetStatus, !status.localManagementAuthorized {
            throw UiError(code: .permissionDenied, message: "Local management authorization is disabled.")
        }
        let driver = try appDriver.attachManagementUnixDriver(
            managementSock: managementSock,
            workspaceId: workspaceId
        )
        attachedManagementMode = .localUnix
        attachManagementDriver(driver, mode: .localUnix)
        _ = refreshTargetStatus()
        return driver
    }

    /// Wave 3B handoff: attach paired remote management session on top of `UiAppDriver`.
    @discardableResult
    func attachManagementPaired(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        guard !isClosed, !isAuthorizationRevoked else { throw UiHostError.managementUnavailable }
        if let status = targetStatus, !status.remoteManagementAuthorized {
            throw UiError(code: .permissionDenied, message: "Remote management authorization is disabled.")
        }
        let driver = try appDriver.attachManagementPairedDriver(
            managementToken: managementToken,
            workspaceId: workspaceId
        )
        attachedManagementMode = .remotePaired
        attachManagementDriver(driver, mode: .remotePaired)
        _ = refreshTargetStatus()
        return driver
    }

    /// Connects a dedicated paired `TroveLibrary` for an independent remote management execution node
    /// and attaches it via `attachManagementPairedLibrary` (E01 / P1-1 / P1-2).
    /// Serialized per role: reuses an identical live connection without reopening, and drains/closes
    /// any previous paired management handle BEFORE opening a replacement so `weft-file-cache` never hits `Busy`.
    @discardableResult
    func attachManagementPairedEndpoint(
        managementNodeId: String,
        managementPairingId: String,
        platformSock: String,
        managementSock: String?,
        managementToken: String,
        workspaceId: String,
        fileGrantToken: String? = nil,
        mediaCacheRoot: String? = nil
    ) async throws -> any UiManagementDriver {
        try await managementPairedAttachLock.withLock {
            guard !isClosed, !isAuthorizationRevoked else { throw UiHostError.managementUnavailable }
            if let status = targetStatus, !status.remoteManagementAuthorized {
                throw UiError(code: .permissionDenied, message: "Remote management authorization is disabled.")
            }
            let baseCacheRoot = mediaCacheRoot
                ?? launchConfiguration?.mediaCacheRoot
                ?? FileManager.default.temporaryDirectory.appendingPathComponent("TroveMediaCache").path
            let trimmedPairing = managementPairingId.trimmingCharacters(in: .whitespacesAndNewlines)
            let roleId = trimmedPairing.isEmpty ? managementNodeId : trimmedPairing
            let role = TroveMediaCacheRole.pairedManagement(identifier: roleId)
            let isolatedCacheRoot = try TroveLaunchConfiguration.ensureIsolatedMediaCacheDirectory(
                baseRoot: baseCacheRoot,
                role: role
            )
            let effectiveGrant = fileGrantToken ?? launchConfiguration?.fileGrantToken
            let key = AttachedEndpointKey(
                role: role,
                platformSock: platformSock,
                managementSock: managementSock,
                workspaceId: workspaceId,
                pairingId: managementPairingId,
                nodeId: managementNodeId,
                token: managementToken,
                fileGrantToken: effectiveGrant,
                isolatedCacheRoot: isolatedCacheRoot
            )

            // P1-1: Identical paired management endpoint already live -> reuse without reopening `weft-file-cache`!
            if attachedManagementPairedEndpointKey == key,
               attachedManagementMode == .remotePaired,
               managementPairedLibrary != nil,
               let existingDriver = managementDriver
            {
                _ = refreshTargetStatus()
                return existingDriver
            }

            // P1-1: Endpoint changed -> drain & close old paired management library BEFORE opening new cache lock!
            if managementPairedLibrary != nil || auxiliaryManagementPairedCloser != nil || attachedManagementMode == .remotePaired {
                await detachManagementSession()
            }

            let pairedLib: TroveLibrary
            if let connector = pairedManagementLibraryConnector {
                pairedLib = try await connector(
                    platformSock,
                    managementSock,
                    workspaceId,
                    effectiveGrant,
                    isolatedCacheRoot,
                    managementPairingId
                )
            } else {
                pairedLib = try await TroveLibrary.connectDaemon(
                    platformSock: platformSock,
                    managementSock: managementSock,
                    workspaceId: workspaceId,
                    fileGrantToken: effectiveGrant,
                    mediaCacheRoot: isolatedCacheRoot,
                    location: .pair(pairingId: managementPairingId)
                )
            }
            do {
                let driver = try await attachManagementPairedLibrary(
                    managementNodeId: managementNodeId,
                    pairedLibrary: pairedLib,
                    managementToken: managementToken,
                    workspaceId: workspaceId
                )
                attachedManagementPairedEndpointKey = key
                return driver
            } catch {
                _ = try? await pairedLib.close()
                throw error
            }
        }
    }

    /// Attach a remote management execution node targeting an independent paired HTTPS `TroveLibrary` (E01 / P1-2).
    @discardableResult
    func attachManagementPairedLibrary(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver {
        guard !isClosed, !isAuthorizationRevoked else { throw UiHostError.managementUnavailable }
        if let status = targetStatus, !status.remoteManagementAuthorized {
            throw UiError(code: .permissionDenied, message: "Remote management authorization is disabled.")
        }
        let driver = try await appDriver.attachManagementPairedLibraryDriver(
            managementNodeId: managementNodeId,
            pairedLibrary: pairedLibrary,
            managementToken: managementToken,
            workspaceId: workspaceId
        )
        await replaceManagementDriver(driver, mode: .remotePaired)
        if let previous = managementPairedLibrary, previous !== pairedLibrary {
            _ = try? await previous.close()
        }
        managementPairedLibrary = pairedLibrary
        auxiliaryManagementPairedCloser = pairedLibrary
        _ = refreshTargetStatus()
        return driver
    }

    /// Attaches any `UiManagementDriver` (production `PortableManagementSessionDriver` or deterministic test driver),
    /// invalidates any previous attachment generation, clears stale management state, closes the previous
    /// driver, starts streaming its snapshots & facts, and syncs live `JobsBadge` counts to the sidebar (3B-P0-4).
    func attachManagementDriver(_ driver: any UiManagementDriver) {
        attachManagementDriver(driver, mode: .external)
    }

    private func attachManagementDriver(_ driver: any UiManagementDriver, mode: AttachedManagementMode) {
        let (previousDriver, previousPairedCloser) = detachManagementStateLocked()
        if previousDriver != nil || previousPairedCloser != nil {
            Task { @MainActor in
                if let previousDriver {
                    _ = try? await previousDriver.close()
                }
                if let previousPairedCloser {
                    _ = try? await previousPairedCloser.closeAuxiliaryLibrary()
                }
            }
        }
        installManagementDriver(driver, mode: mode)
    }

    /// Async variant awaiting `previousDriver.close()` before attaching the replacement driver (3B-P0-4).
    func replaceManagementDriver(_ driver: any UiManagementDriver) async {
        await replaceManagementDriver(driver, mode: .external)
    }

    private func replaceManagementDriver(_ driver: any UiManagementDriver, mode: AttachedManagementMode) async {
        await detachManagementSession()
        guard !isClosed, !isAuthorizationRevoked else {
            _ = try? await driver.close()
            return
        }
        installManagementDriver(driver, mode: mode)
    }

    /// Detaches and closes the current management session AND any paired management library,
    /// immediately clearing cached snapshots & notifying observers (3B-P0-4, P0-2).
    func detachManagementSession() async {
        let (previousDriver, previousPairedCloser) = detachManagementStateLocked()
        if let previousDriver {
            _ = try? await previousDriver.close()
        }
        if let previousPairedCloser {
            do {
                let outcome = try await previousPairedCloser.closeAuxiliaryLibrary()
                if let err = outcome.firstError {
                    recordError(UiError(code: .internal, message: "Management paired library close error: \(err)"))
                }
            } catch {
                recordError(error)
            }
        }
    }

    private func detachManagementStateLocked() -> ((any UiManagementDriver)?, (any CloseableLibraryHandle)?) {
        managementAttachmentGeneration &+= 1
        managementTasks.forEach { $0.cancel() }
        managementTasks.removeAll()
        managementWatermark = EnvelopeWatermark()
        let previousDriver = managementDriver
        let previousPairedCloser = auxiliaryManagementPairedCloser
        managementDriver = nil
        attachedManagementMode = .none
        managementPairedLibrary = nil
        auxiliaryManagementPairedCloser = nil
        attachedManagementPairedEndpointKey = nil
        managementSnapshot = nil
        lastSyncedJobsBadge = nil
        for observer in managementClearedObservers.values {
            observer()
        }
        return (previousDriver, previousPairedCloser)
    }

    private func installManagementDriver(_ driver: any UiManagementDriver, mode: AttachedManagementMode) {
        let generation = managementAttachmentGeneration
        managementDriver = driver
        attachedManagementMode = mode

        if let initial = try? driver.snapshot() {
            applyManagementEnvelope(initial, generation: generation)
        }

        let frames = driver.rowUpdates()
        let stateTask = Task { @MainActor [weak self] in
            var cursor = UiRowCursor<ManagementSnapshot>()
            do {
                for try await frame in frames {
                    guard let self, !Task.isCancelled, !self.isClosed, !self.isAuthorizationRevoked,
                          self.managementAttachmentGeneration == generation else { break }
                    do {
                        if let update = try cursor.receive(frame, reload: { try driver.snapshot() }) {
                            self.applyManagementEnvelope(update.envelope, generation: generation, decoded: update.model)
                        }
                    } catch {
                        self.recordError(error)
                    }
                }
            } catch {
                if !Task.isCancelled { self?.recordError(error) }
            }
        }
        let facts = driver.facts()
        let factTask = Task { @MainActor [weak self] in
            do {
                for try await fact in facts where fact.kind == "delivery_gap" {
                    guard let self, !Task.isCancelled, !self.isClosed, !self.isAuthorizationRevoked,
                          self.managementAttachmentGeneration == generation else { break }
                    if let current = try? driver.snapshot() {
                        self.applyManagementEnvelope(current, generation: generation)
                    }
                }
            } catch {}
        }
        managementTasks = [stateTask, factTask]
    }

    /// Returns the attached `UiManagementDriver` or attaches via configured independent management
    /// execution target (paired remote management token OR local Unix management socket).
    /// Enforces `targetStatus` authorization FIRST so disabled management NEVER operates (P0-2).
    @discardableResult
    func ensureManagementSession() throws -> any UiManagementDriver {
        guard !isClosed, !isAuthorizationRevoked else {
            throw UiHostError.managementUnavailable
        }
        let status = targetStatus
        let allowLocal = status?.localManagementAuthorized ?? (launchConfiguration?.localManagementAuthorized ?? true)
        let allowRemote = status?.remoteManagementAuthorized ?? (launchConfiguration?.remoteManagementAuthorized ?? true)

        if !allowLocal && !allowRemote {
            throw UiError(code: .permissionDenied, message: "Management authorization is disabled.")
        }
        if let existing = managementDriver {
            if attachedManagementMode == .localUnix && !allowLocal {
                throw UiError(code: .permissionDenied, message: "Local management authorization is disabled.")
            }
            if attachedManagementMode == .remotePaired && !allowRemote {
                throw UiError(code: .permissionDenied, message: "Remote management authorization is disabled.")
            }
            return existing
        }
        if let config = launchConfiguration {
            // Respect explicit remote management token target independently of local library target.
            if allowRemote,
               let token = config.managementToken,
               !token.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            {
                let driver = try appDriver.attachManagementPairedDriver(
                    managementToken: token,
                    workspaceId: config.workspaceId
                )
                attachManagementDriver(driver, mode: .remotePaired)
                _ = refreshTargetStatus()
                return driver
            }
            if allowLocal,
               let sock = config.managementSock,
               !sock.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            {
                let driver = try appDriver.attachManagementUnixDriver(
                    managementSock: sock,
                    workspaceId: config.workspaceId
                )
                attachManagementDriver(driver, mode: .localUnix)
                _ = refreshTargetStatus()
                return driver
            }
        }
        throw UiHostError.managementUnavailable
    }

    private func applyManagementEnvelope(
        _ envelope: UiSnapshotEnvelope, generation: UInt64, decoded supplied: ManagementSnapshot? = nil
    ) {
        var watermark = managementWatermark
        guard generation == managementAttachmentGeneration, !isAuthorizationRevoked,
              watermark.shouldAcceptRows(envelope),
              let decoded = supplied ?? (try? UiJson.decode(ManagementSnapshot.self, from: envelope.json))
        else { return }
        managementWatermark = watermark
        managementSnapshot = decoded
        for observer in managementObservers.values {
            observer(decoded)
        }
        let badge = decoded.activity.badge
        if badge != lastSyncedJobsBadge {
            lastSyncedJobsBadge = badge
            Task { @MainActor [weak self] in
                guard let self, !self.isClosed, self.managementAttachmentGeneration == generation else { return }
                _ = await self.dispatchWorkspace(.updateJobsBadge(badge: badge))
            }
        }
    }

    @discardableResult
    func dispatchSubscription(_ intent: SubscriptionOpsIntent) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchSubscriptionJson(intentJson: json)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration {
                recordError(error)
            }
            return managementSnapshot
        }
    }

    @discardableResult
    func dispatchRoute(_ intent: RouteOpsIntent) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchRouteJson(intentJson: json)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration {
                recordError(error)
            }
            return managementSnapshot
        }
    }

    @discardableResult
    func dispatchActivity(_ intent: ActivityIntent) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchActivityJson(intentJson: json)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration {
                recordError(error)
            }
            return managementSnapshot
        }
    }

    @discardableResult
    func pauseJob(runCommandId: String) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let envelope = try await driver.pauseJob(runCommandId: runCommandId)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration { recordError(error) }
            return managementSnapshot
        }
    }

    @discardableResult
    func resumeJob(runCommandId: String) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let envelope = try await driver.resumeJob(runCommandId: runCommandId)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration { recordError(error) }
            return managementSnapshot
        }
    }

    @discardableResult
    func cancelJob(runCommandId: String) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let envelope = try await driver.cancelJob(runCommandId: runCommandId)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration { recordError(error) }
            return managementSnapshot
        }
    }

    @discardableResult
    func runSubscriptionNow(
        requestId: String,
        subscriptionId: String,
        expectedRevision: UInt64,
        enqueueIfBusy: Bool
    ) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let envelope = try await driver.runSubscriptionNow(
                requestId: requestId,
                subscriptionId: subscriptionId,
                expectedRevision: expectedRevision,
                enqueueIfBusy: enqueueIfBusy
            )
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration { recordError(error) }
            return managementSnapshot
        }
    }

    @discardableResult
    func withdrawPendingRunNow(
        subscriptionId: String,
        requestId: String,
        expectedRevision: UInt64
    ) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let envelope = try await driver.withdrawPendingRunNow(
                subscriptionId: subscriptionId,
                requestId: requestId,
                expectedRevision: expectedRevision
            )
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration { recordError(error) }
            return managementSnapshot
        }
    }

    /// Reads the authoritative D06 `BatchViewOpenContext` from the active `UiManagementDriver`.
    func currentViewThisBatchContext() -> BatchViewOpenContext? {
        if let driver = managementDriver,
           let json = try? driver.viewThisBatchContextJson(),
           let decoded = try? UiJson.decode(BatchViewOpenContext.self, from: json)
        {
            return decoded
        }
        return managementSnapshot?.activity.viewThisBatch?.openContext
    }

    /// Wave 3B handoff: open a `TroveUiViewEditor` session for creating or editing a `trove:view`.
    func openViewEditor(existingViewId: String? = nil, canPublishMounts: Bool? = nil) async throws -> TroveUiViewEditor {
        guard let uiApp else { throw UiHostError.viewEditorUnavailable }
        let allowPublish = canPublishMounts ?? self.canPublishMounts
        return try await uiApp.openViewEditor(existingViewId: existingViewId, canPublishMounts: allowPublish)
    }

    /// Opens a `UiViewEditorDriver` using the injectable factory (for tests) or `appDriver.openViewEditorDriver`.
    func openViewEditorDriver(existingViewId: String? = nil, canPublishMounts: Bool? = nil) async throws -> any UiViewEditorDriver {
        guard closeTask == nil, !isClosed, !isAuthorizationRevoked else { throw UiHostError.viewEditorUnavailable }
        pendingEditorOperations += 1
        defer { finishEditorOperation() }
        // Never mint a replacement command while its previous ID may still be on disk.
        if pendingSaveAsLedgerRestoreFailed {
            try restorePendingSaveAsLedger()
        }
        let allowPublish = canPublishMounts ?? self.canPublishMounts
        if let factory = viewEditorDriverFactory {
            return try await factory(existingViewId, allowPublish)
        }
        return try await appDriver.openViewEditorDriver(existingViewId: existingViewId, canPublishMounts: allowPublish)
    }

    // MARK: - Cross-Session Fact Handling (Ordered Audio, Rating Propagation, Media Open, Auth)

    private func handleWorkspaceFact(_ fact: UiFactEvent) async {
        guard fact.kind.hasPrefix("work.") || fact.kind == "delivery_gap" else { return }
        do {
            let state = try await workspaceDriver.reconcileWork()
            applyWorkspaceEnvelope(state.snapshot)
            for task in state.unacknowledged {
                let identity = HostTask(sessionId: task.sessionId, generation: task.generation, taskId: task.taskId)
                guard submittedWorkspaceReplies[identity] != nil else { continue }
                _ = try workspaceDriver.acknowledgeWork(task: task)
                submittedWorkspaceReplies.removeValue(forKey: identity)
            }
            startWorkspaceWork()
        } catch {
            if !isClosed { recordError(error) }
        }
    }

    private func startWorkspaceWork() {
        guard workspaceWorkTask == nil, !pendingWorkspaceWork.isEmpty else { return }
        workspaceWorkTask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer { workspaceWorkTask = nil }
            while let pending = pendingWorkspaceWork.first {
                let identity = pending.identity
                do {
                    if submittedWorkspaceReplies[identity] == nil {
                        // Coalesced state may already have withdrawn this pane.
                        guard try workspaceDriver.workDisposition(task: identity.native) == .outstanding else {
                            pendingWorkspaceWork.removeFirst()
                            continue
                        }
                        var failure: UiError?
                        do { try await executeWorkspaceWorkDirective(pending.work) }
                        catch {
                            recordError(error)
                            failure = (error as? UiError) ?? UiError(code: .internal, message: error.localizedDescription)
                        }
                        let reply = try WorkspaceCompletion(pending.work, error: failure)
                        submittedWorkspaceReplies[identity] = try UiJson.encode(reply)
                    }
                    guard let json = submittedWorkspaceReplies[identity] else { return }
                    let result = try await workspaceDriver.submit(identity, json: json)
                    applyWorkspaceEnvelope(result.state.snapshot)
                    if result.disposition != .retired {
                        _ = try workspaceDriver.acknowledgeWork(task: identity.native)
                    }
                    submittedWorkspaceReplies.removeValue(forKey: identity)
                    pendingWorkspaceWork.removeAll { $0.identity == identity }
                } catch {
                    if (try? workspaceDriver.workDisposition(task: identity.native)) == .retired {
                        submittedWorkspaceReplies.removeValue(forKey: identity)
                        pendingWorkspaceWork.removeAll { $0.identity == identity }
                        continue
                    }
                    recordError(error)
                    return
                }
            }
        }
    }

    /// Compare identities across *all* tabs. Moving an existing pane keeps it alive.
    private func retireRemovedPanes(from old: WorkspaceSnapshot?, to next: WorkspaceSnapshot) {
        guard let old, !isClosed else { return }
        let before = old.tabs.values.flatMap { $0.root.collectPanes() }
        let after = next.closed ? [] : next.tabs.values.flatMap { $0.root.collectPanes() }
        let panes = Set(before.map(\.paneId)).subtracting(after.map(\.paneId))
        let views = Set(before.compactMap { $0.viewState?.sessionId }).subtracting(after.compactMap { $0.viewState?.sessionId })
        let media = Set(before.filter { $0.mediaState != nil }.map(\.paneId))
            .subtracting(after.filter { $0.mediaState != nil }.map(\.paneId))
        guard !panes.isEmpty || !views.isEmpty || !media.isEmpty else { return }
        let previous = workspaceCleanup
        workspaceCleanup = Task { @MainActor [weak self] in
            await previous?.value
            guard let self else { return }
            let live = workspaceSnapshot?.closed == false ? workspaceSnapshot?.tabs.values.flatMap { $0.root.collectPanes() } ?? [] : []
            await drainSubtreeResources(
                paneIds: Array(panes.subtracting(live.map(\.paneId))),
                viewSessionIds: Array(views.subtracting(live.compactMap { $0.viewState?.sessionId })),
                mediaPaneIds: Array(media.subtracting(live.filter { $0.mediaState != nil }.map(\.paneId)))
            )
        }
    }

    private func executeWorkspaceWorkDirective(_ directive: WorkspaceWorkDirective) async throws {
        switch directive {
        case let .muteAudioPane(paneId):
            // 3A-P1-3: Strictly await native libmpv mute completion BEFORE any subsequent apply_audio_state directive!
            audioEventLog.append(.muteAudioPane(paneId: paneId))
            if let participant = mediaParticipants[paneId]?.value {
                await participant.applyMuteAudioImmediately()
            }

        case let .applyAudioState(paneId, volume, effectiveMuted):
            audioEventLog.append(.applyAudioState(paneId: paneId, volume: volume, effectiveMuted: effectiveMuted))
            if let participant = mediaParticipants[paneId]?.value {
                await participant.applyAudioState(volume: volume, effectiveMuted: effectiveMuted)
            }

        case let .stopAudioTrack(paneId):
            audioEventLog.append(.stopAudioTrack(paneId: paneId))
            if let participant = mediaParticipants[paneId]?.value {
                await participant.stopAudioTrackImmediately()
            }

        case let .pauseMediaPane(paneId):
            audioEventLog.append(.pauseMediaPane(paneId: paneId))
            mediaParticipants[paneId]?.value?.pauseMediaFromWorkspace()

        case let .resumeMediaPane(paneId, positionMs):
            // Never auto-resume while app scene is backgrounded or auth revoked.
            guard !isBackgrounded, !isAuthorizationRevoked else { throw UiError(code: .failedPrecondition, message: "Audio resume is not permitted") }
            audioEventLog.append(.resumeMediaPane(paneId: paneId, positionMs: positionMs))
            mediaParticipants[paneId]?.value?.resumeMediaFromWorkspace(positionMs: positionMs)

        case let .openMediaInPane(tabId, paneId, media):
            guard !isAuthorizationRevoked, !isClosed else { throw UiError(code: .unauthenticated, message: "Media access revoked") }
            if let pending = consumePendingMediaOpenSource(for: media),
               viewDrivers[pending.sessionId] != nil
            {
                sequenceOpenedPaneIds.insert(paneId)
                if let stageVC = mediaParticipants[paneId]?.value as? MediaStageViewController {
                    stageVC.tabId = tabId
                }
                let opened = await openMediaSequenceFromView(
                    paneId: paneId,
                    tabId: tabId,
                    sourceSessionId: pending.sessionId,
                    anchorRowId: pending.target.rowId,
                    anchorMemberIndex: pending.memberIndex,
                    anchorFileId: pending.target.fileId
                )
                guard opened != nil else { throw UiError(code: .unavailable, message: "Unable to open media sequence") }
            } else {
                bindMediaStageToWorkspace(paneId: paneId, tabId: tabId, activateAudioOnTransition: true)
                mediaParticipants[paneId]?.value?.openMediaBindingFromWorkspace(media, tabId: tabId)
            }

        case let .cloneViewSession(_, toSessionId, context):
            // 3A-P1-8 & B01/B08: Restore full cloned view pane context including active searchQuery,
            // selection, anchor, and device list column preferences atomically via Rust.
            let payload = ViewOpenContextPayload(
                layout: context.layout,
                columnPath: context.columnPath,
                queryOverrideJson: context.queryOverrideJson,
                selection: context.selection,
                anchor: context.anchor,
                searchQuery: context.searchQuery,
                listColumnPrefs: loadListColumnPreferences(forViewId: context.viewId)
            )
            let contextJson = try UiJson.encode(payload)
            guard let opened = try await ensureViewSession(
                sessionId: toSessionId,
                viewId: context.viewId,
                contextJson: contextJson
            ) else { return }
            switch opened.phase {
            case .error, .disconnected: return
            default: break
            }
            if let searchQuery = context.searchQuery, !searchQuery.isEmpty {
                await restoreSearchContextIfNeeded(
                    sessionId: toSessionId,
                    searchQuery: searchQuery,
                    selection: context.selection,
                    anchor: context.anchor
                )
            }

        case let .drainTabResources(_, paneIds, viewSessionIds, mediaPaneIds):
            await drainSubtreeResources(
                paneIds: paneIds,
                viewSessionIds: viewSessionIds,
                mediaPaneIds: mediaPaneIds
            )

        case let .drainAllSessions(paneIds, viewSessionIds, mediaPaneIds):
            await drainSubtreeResources(
                paneIds: paneIds,
                viewSessionIds: viewSessionIds,
                mediaPaneIds: mediaPaneIds
            )

        case .persistWorkspace, .unknown:
            break
        }
    }

    private func handleViewFact(sessionId: String, fact: UiFactEvent) async {
        switch fact.kind {
        case "media_open_ready":
            // 3A-P1-2 & B03: Decode typed Rust envelope and record the source view so
            // `open_media_in_pane` opens the full Rust-backed multi-member continuous sequence!
            let decodedTarget: MediaOpenTarget?
            if let wrapped = try? UiJson.decode(MediaOpenReadyFact.self, from: fact.json) {
                decodedTarget = wrapped.target
            } else if let direct = try? UiJson.decode(MediaOpenTarget.self, from: fact.json) {
                decodedTarget = direct
            } else {
                decodedTarget = nil
            }
            guard let target = decodedTarget else { return }
            guard let viewSnap = viewSnapshots[sessionId],
                  target.sessionId == sessionId,
                  target.queryGeneration == viewSnap.generation
            else { return }
            guard let ws = workspaceSnapshot else { return }

            registerPendingMediaOpenSource(
                sessionId: sessionId,
                queryGeneration: viewSnap.generation,
                target: target,
                memberIndex: nil
            )

            for tab in ws.tabs.values {
                if let pane = tab.root.collectPanes().first(where: { $0.viewState?.sessionId == sessionId }) {
                    _ = await dispatchWorkspace(.doubleClickMedia(
                        tabId: tab.tabId,
                        paneId: pane.paneId,
                        media: target.asPaneBinding
                    ))
                    break
                }
            }

        case "action_requested":
            if let requested = try? UiJson.decode(ViewActionRequestedFact.self, from: fact.json) {
                consumedViewActionRequests.append(requested)
                for observer in viewActionRequestedObservers.values {
                    observer(requested)
                }
                // A05: Execute row-level actions (e.g. `work.rate`, `work.clearRating`) through `ActionCenter`
                // and settle the view's pending command token once dispatched!
                if let rowId = requested.rowId,
                   !rowId.isEmpty,
                   requested.actionKey != "view.rerandomize",
                   requested.actionKey != "rerandomize"
                {
                    let pending = pendingRowActions.removeValue(forKey: requested.commandId)
                    if requested.actionKey == "item.open" || requested.actionKey == "item.preview" {
                        _ = await dispatchView(sessionId: sessionId, .openMedia(rowId: rowId, memberIndex: nil))
                    } else if let pending, pending.sessionId == sessionId, pending.target.rowId == rowId {
                        _ = await dispatchViewRowAction(
                            sessionId: sessionId,
                            target: pending.target,
                            actionKey: requested.actionKey,
                            commandId: requested.commandId,
                            payloadJson: pending.payload
                        )
                    }
                    _ = await dispatchView(sessionId: sessionId, .actionSettled(commandId: requested.commandId))
                }
            }

        case "view_re_randomized":
            if let rerand = try? UiJson.decode(ViewReRandomizedFact.self, from: fact.json) {
                await reloadViewsCatalog()
                for observer in viewRerandomizedObservers.values {
                    observer(rerand)
                }
            }

        case "action_failed":
            if let failed = try? UiJson.decode(ViewActionFailedFact.self, from: fact.json) {
                pendingRowActions.removeValue(forKey: failed.commandId)
                recordError(failed.error)
                for observer in viewActionFailedObservers[sessionId, default: [:]].values {
                    observer(failed)
                }
            }

        case "work_excluded_by_filter":
            // Active playback is explicitly preserved when a rated Work leaves an unrated filter view (A06/F02).
            break

        case "authorization_revoked":
            // 3A-P0-1: View-level authorization revocation immediately clears protected surfaces & sessions.
            await handleAuthorizationRevoked(reason: "View authorization revoked")

        case "sort_rejected":
            if let rejected = try? UiJson.decode(SortRejectedFact.self, from: fact.json) {
                recordError(rejected.error)
            }

        default:
            break
        }
    }

    /// Applies Rust's synchronous `InspectorWriteDecision` directly without Swift cross-session glue,
    /// consulting `TroveUiCoordinatorHandle.resolveWorkRatingContextJson` when available (Sink 3).
    private func applyPreparedInspectorWrite(paneId: String, actionKey: String, decisionJson: String?) async throws {
        guard !isClosed, !isAuthorizationRevoked else { return }
        guard let decisionJson,
              let decision = try? UiJson.decode(InspectorWriteDecision.self, from: decisionJson),
              decision.admission == "applied", decision.facts.count == 1,
              let event = decision.facts.first else {
            throw UiError(code: .failedPrecondition, message: "Missing inspector write decision")
        }
        switch event {
        case let .writePrepared(frozen) where frozen.actionKey == actionKey:
            if case let .object(params) = frozen.params, let work = params["keyboard_work_id"] {
                guard work == .string(frozen.targetId),
                      params["keyboard_binding_id"] == (frozen.bindingId.map(JSONValue.string) ?? .null),
                      let inspector = keyboardRatingInspector(paneId: paneId),
                      inspector.resolvedWorkId == frozen.targetId,
                      (inspector.resolvedBindingId ?? inspector.target?.bindingId) == frozen.bindingId,
                      let rowId = inspector.target?.rowId,
                      params["keyboard_row_id"] == .string(rowId) else { return }
            }
            guard let ratingInput = Self.parseRatingInput(actionKey: frozen.actionKey, params: frozen.params) else {
                return
            }
            var activeFilterMayExclude = false
            if case let .object(dict) = frozen.params,
               case let .bool(mayExclude) = dict["active_filter_may_exclude"] {
                activeFilterMayExclude = mayExclude
            }
            // P1-8: Preserve `FrozenWriteTarget`'s `nil == unrated` invariant verbatim —
            // NEVER substitute a stale coordinator rating when `frozen.previousRating100 == nil`!
            _ = await dispatchAction(.rateWork(
                commandId: UUIDv7.generate(),
                workId: frozen.targetId,
                bindingId: frozen.bindingId,
                expectedVersion: frozen.expectedVersion,
                previousRating100: frozen.previousRating100,
                input: ratingInput,
                activeFilterMayExclude: activeFilterMayExclude
            ))

        case let .writeRejected(rejectedKey, reason) where rejectedKey == actionKey:
            lastErrorMessage = reason
            for observer in inspectorWriteRejectedObservers[paneId, default: [:]].values {
                observer(actionKey, reason)
            }

        default:
            throw UiError(code: .failedPrecondition, message: "Inspector decision did not match the requested action")
        }
    }

    private static func parseRatingInput(actionKey: String, params: JSONValue) -> WorkRatingInput? {
        if actionKey == "work.clearRating" || actionKey == "work.clear_rating" {
            return .clear
        }
        guard actionKey == "work.rate", case let .object(dict) = params else { return nil }
        if case let .uint(stars) = dict["stars"], stars >= 1 && stars <= 5 {
            return .stars(stars: UInt8(stars))
        }
        if case let .int(stars) = dict["stars"], stars >= 1 && stars <= 5 {
            return .stars(stars: UInt8(stars))
        }
        if case let .int(exact) = dict["rating100"] {
            return .exact(rating100: exact)
        }
        if case let .uint(raw) = dict["rating100"], let exact = Int64(exactly: raw) {
            return .exact(rating100: exact)
        }
        return nil
    }

    private func handleActionCenterFact(_ fact: UiFactEvent) async {
        switch fact.kind {
        case "work_rating_committed":
            guard let committed = try? UiJson.decode(WorkRatingCommittedFact.self, from: fact.json) else { return }
            // Authoritative view refiltering & resorting is performed exclusively by Rust `TroveUiApp`
            // (never patched with hardcoded `removedFromFilter = false` in Swift! A06/F02).
            // Propagate confirmed rating & OCC version to every open InspectorSession.
            for paneId in Array(inspectorDrivers.keys) {
                _ = await dispatchInspector(
                    paneId: paneId,
                    .workRatingUpdated(
                        workId: committed.workId,
                        newRating100: committed.newRating100,
                        newVersion: committed.confirmedVersion
                    )
                )
            }

        case "conflict_requires_reload":
            guard let conflict = try? UiJson.decode(ConflictRequiresReloadFact.self, from: fact.json) else { return }
            for observer in conflictObservers.values {
                observer(conflict)
            }

        case "command_rejected":
            if let rejected = try? UiJson.decode(ActionCommandRejectedFact.self, from: fact.json) {
                recordError(rejected.error)
            }

        default:
            break
        }
    }

    private func handleConnectionFact(_ fact: UiFactEvent) async {
        if fact.kind == "authorization_revoked" {
            let reason = (try? UiJson.decode([String: String].self, from: fact.json))?["reason"]
                ?? "Authorization revoked"
            await handleAuthorizationRevoked(reason: reason)
        }
    }

    /// 3A-P0-1 & 3B-P0-4: Immediately invalidates ALL views, inspectors, view editors, management state,
    /// thumbnails, and detaches/drains all protected media surfaces on authorization revocation.
    func handleAuthorizationRevoked(reason: String) async {
        isAuthorizationRevoked = true
        #if TROVE_LIBERIKA
        onlineMedia = nil
        #endif
        discardAdjacentImages()
        mediaStageSnapshots.removeAll()
        // A concurrent close can unregister a pane at the first suspension point.
        var participantsToDetach = retiringMediaParticipants
        for (paneId, weakRef) in mediaParticipants {
            if let participant = weakRef.value {
                participantsToDetach[paneId] = participant
            }
        }
        for participant in participantsToDetach.values {
            participant.detachProtectedMediaForAuthRevocation()
        }
        pendingMediaOpenSourcesByKey.removeAll()
        sequenceOpenedPaneIds.removeAll()
        for (_, task) in inFlightViewOpens {
            task.cancel()
        }
        inFlightViewOpens.removeAll()

        // 1. Clear views catalog.
        viewsCatalog = .init()
        for observer in viewsCatalogObservers.values {
            observer(viewsCatalog)
        }

        // 2. Immediately push empty permissionDenied snapshots and close all open ViewSessions.
        for (sessionId, existing) in viewSnapshots {
            let revoked = ViewSnapshot(
                sessionId: sessionId,
                viewId: existing.viewId,
                title: existing.title,
                sourceKind: existing.sourceKind,
                generation: existing.generation + 1,
                revision: existing.revision + 1,
                phase: .permissionDenied,
                capabilities: ViewCapabilities(canSearch: false, canRate: false, canEditView: false, canRerandomize: false, supportedLayouts: [existing.layout]),
                layout: existing.layout,
                rows: []
            )
            viewSnapshots[sessionId] = revoked
            for observer in viewObservers[sessionId, default: [:]].values {
                observer(revoked)
            }
        }
        let oldViewDrivers = viewDrivers
        viewDrivers.removeAll()
        viewTasks.values.flatMap { $0 }.forEach { $0.cancel() }
        viewTasks.removeAll()
        viewWatermarks.removeAll()
        for participant in participantsToDetach.values {
            await participant.stopAudioTrackImmediately()
        }
        #if TROVE_LIBERIKA
        do { try await uiApp?.revokeOnlineMedia() } catch { recordError(error) }
        #endif
        for (_, driver) in oldViewDrivers {
            _ = try? await driver.close()
        }

        // 3. Clear and close all InspectorSessions.
        for (paneId, existing) in inspectorSnapshots {
            let revoked = InspectorSnapshot(
                generation: existing.generation + 1,
                phase: .permissionDenied,
                target: nil,
                detail: nil,
                canPreview: false,
                canRate: false,
                ratingDisabledReason: "unauthorized"
            )
            inspectorSnapshots[paneId] = revoked
            for observer in inspectorObservers[paneId, default: [:]].values {
                observer(revoked)
            }
        }
        let oldInspectorDrivers = inspectorDrivers
        inspectorDrivers.removeAll()
        inspectorTasks.values.forEach { $0.cancel() }
        inspectorTasks.removeAll()
        inspectorWatermarks.removeAll()
        for (_, driver) in oldInspectorDrivers {
            _ = try? await driver.close()
        }

        // 4. Close any open View Editors immediately.
        let editorInvalidators = Array(activeViewEditorInvalidators.values)
        activeViewEditorInvalidators.removeAll()
        for invalidate in editorInvalidators {
            await invalidate()
        }

        // 5. Detach and clear management sessions (3B-P0-4).
        await detachManagementSession()

        // 6. Withdraw all gallery thumbnails and evict all cached decoded UIImages.
        let revokedViewportId = thumbnailSnapshot?.viewportId ?? "revoked"
        let revokedGeneration = max(thumbnailSnapshot?.generation ?? 0, thumbnailWatermark.generation) + 1
        thumbnailSnapshot = nil
        revokedThumbnailPendingWork.removeAll()
        _ = try? coordinatorDriver?.revokeScopedSource(sourceLabel: reason)
        for (id, task) in activeThumbnailTasks where deliveredThumbnailReplies[id] == nil { task.cancel() }
        stagedThumbnails.removeAll()
        visibleLeaseByKey.removeAll()
        let evictedKeys = Array(decodedThumbnails.keys)
        decodedThumbnails.removeAll()
        adoptedThumbnails.removeAll()
        for key in evictedKeys {
            for observer in thumbnailImageObservers.values {
                observer(key, nil)
            }
        }
        _ = await dispatchThumbnails(.setViewport(
            viewportId: revokedViewportId,
            generation: revokedGeneration,
            visible: [],
            prefetch: []
        ))
        await reconcileThumbnails()
        for task in Array(activeThumbnailTasks.values) {
            await task.value
        }

        // 7. Join any close already in progress before releasing the driver.
        for (paneId, participant) in participantsToDetach {
            retiringMediaParticipants[paneId] = participant
        }
        _ = await closeMediaStages(Set(participantsToDetach.keys).union(mediaStageDrivers.keys))

        for observer in authRevokedObservers.values {
            observer(reason)
        }
    }

    private func handleMediaStageFact(paneId: String, fact: UiFactEvent) {
        if fact.kind == "delivery_gap" {
            guard let driver = mediaStageDrivers[paneId] else { return }
            Task { @MainActor [weak self] in
                do {
                    let state = try await driver.reconcileWork()
                    if let self, mediaStageDrivers[paneId] === driver {
                        applyMediaStageEnvelope(paneId: paneId, envelope: state.snapshot)
                    }
                    for task in state.unacknowledged {
                        let id = HostTask(sessionId: task.sessionId, generation: task.generation, taskId: task.taskId)
                        if self?.submittedMediaReplies[id] != nil {
                            _ = try driver.acknowledgeWork(task: task)
                            self?.submittedMediaReplies.removeValue(forKey: id)
                        }
                    }
                } catch { self?.recordError(error) }
            }
            return
        }
        if fact.kind == "work.cancel_task" {
            struct CancelPayload: Decodable { let task_id: UInt64 }
            if let payload = try? UiJson.decode(CancelPayload.self, from: fact.json) {
                for observer in mediaCancelObservers[paneId, default: [:]].values {
                    observer(payload.task_id)
                }
            }
            return
        }
        if fact.kind.hasPrefix("work."),
           let pending = try? UiJson.decode(PendingMediaStageWork.self, from: fact.json)
        {
            guard !isAuthorizationRevoked || pending.isNativeDrainWork else { return }
            for observer in mediaWorkObservers[paneId, default: [:]].values {
                observer(pending)
            }
        }
    }

    // MARK: - Scene Background / Foreground Lifecycle

    /// Called on `sceneDidEnterBackground`: pauses all mounted media stages and withdraws active audio.
    func pauseAllMediaForBackground() async {
        isBackgrounded = true
        #if TROVE_LIBERIKA
        do { try await onlineMedia?.subscriptions().stopScheduler() } catch { recordError(error) }
        #endif
        for participant in mediaParticipants.values {
            if let p = participant.value {
                p.pauseMediaFromWorkspace()
                await p.applyMuteAudioImmediately()
            }
        }
        for paneId in Array(mediaStageDrivers.keys) {
            _ = await dispatchMediaStage(paneId: paneId, .pause)
        }
    }

    /// Called on `sceneWillEnterForeground` / `sceneDidBecomeActive`:
    /// restores workspace paused (never auto-playing!) and reconciles connection state.
    func restoreFromBackgroundPaused() async {
        guard !Task.isCancelled, !isClosed, closeTask == nil, !isAuthorizationRevoked else { return }
        isBackgrounded = false
        #if TROVE_LIBERIKA
        await bindOnlineMedia()
        #endif
        for participant in mediaParticipants.values {
            participant.value?.pauseMediaFromWorkspace()
        }
        // Rust owns both the wall-clock sample and the preview identity.
        // Foregrounding never establishes a new management connection.
        if let driver = managementDriver {
            let generation = managementAttachmentGeneration
            do {
                let envelope = try await driver.refreshSubscriptionClock()
                if !Task.isCancelled, !isBackgrounded, closeTask == nil, managementDriver === driver {
                    applyManagementEnvelope(envelope, generation: generation)
                }
            } catch {
                if !Task.isCancelled, !isBackgrounded, closeTask == nil,
                   managementAttachmentGeneration == generation, managementDriver === driver {
                    recordError(error)
                }
            }
        }
        guard !Task.isCancelled, !isBackgrounded, closeTask == nil, !isAuthorizationRevoked else { return }
        _ = await dispatchAction(.reconcilePending)
        if permissionsInitialized && !isReadOnlyEnforced {
            await reconcileAllPendingSaveAs()
        }
    }

    // MARK: - Cooperative Resource Drain & Close

    private func startMediaClose(_ paneId: String) -> MediaStageClose {
        if let existing = mediaStageCloses[paneId] { return existing }
        let participant = retiringMediaParticipants[paneId] ?? mediaParticipants[paneId]?.value
        let flushBeforeClose: (@MainActor () async -> Void)?
        if !isAuthorizationRevoked,
           let snapshot = mediaStageSnapshots[paneId],
           snapshot.playbackState == .ended || (snapshot.positionIsExplicit && snapshot.positionMs == 0),
           let tabId = currentTabId(forPaneId: paneId) ?? workspaceSnapshot?.activeTabId
        {
            flushBeforeClose = { [weak self] in
                _ = await self?.syncMediaStageToWorkspace(paneId: paneId, tabId: tabId, activateAudio: false)
            }
        } else {
            flushBeforeClose = nil
        }
        let owner = MediaStageClose(
            driver: mediaStageDrivers[paneId],
            participant: participant,
            flushBeforeClose: flushBeforeClose
        )
        mediaStageCloses[paneId] = owner
        return owner
    }

    private static func isTerminalMediaClosePhase(_ phase: MediaStageClosePhase?) -> Bool {
        switch phase {
        case .closed, .awaitingRustClose: return true
        default: return false
        }
    }

    private func mediaStreamEnded(_ paneId: String, driver: any UiMediaStageDriver, error: Error?) {
        guard !Task.isCancelled, mediaStageDrivers[paneId] === driver else { return }
        // Normal shutdown (including revocation close, workspace-initiated drain, or a
        // coalesced watch EOF after backend_closed) must await driver.close()'s authoritative
        // report rather than racing an interruption error onto MediaStageClose.
        if error == nil {
            let drain = mediaDrainStates[paneId]
            let livePhase: MediaStageClosePhase? = (try? driver.snapshot()).flatMap {
                try? UiJson.decode(MediaStageSnapshot.self, from: $0.json).closePhase
            }
            if (Self.isTerminalMediaClosePhase(drain?.closePhase) && drain?.hasPendingDrainWork != true)
                || drain?.backendCloseSubmitted == true
                || Self.isTerminalMediaClosePhase(livePhase)
            {
                return
            }
        }
        let message = error?.localizedDescription ?? "Media state stream ended before close was acknowledged"
        startMediaClose(paneId).interrupted(message)
    }

    private func closeMediaStages(_ paneIds: Set<String>) async -> [String] {
        // Start every timer before awaiting any one pane. Keep drivers and
        // observers registered while their host handoffs are still admissible.
        let owners = paneIds.sorted().filter {
            mediaStageDrivers[$0] != nil || retiringMediaParticipants[$0] != nil || mediaParticipants[$0]?.value != nil
        }.map { ($0, startMediaClose($0)) }
        var errors: [String] = []
        for (paneId, owner) in owners {
            let stageErrors = await owner.outcome.value
            errors.append(contentsOf: stageErrors.map { "media[\(paneId)]: \($0)" })
            guard mediaStageCloses[paneId] === owner else { continue }
            mediaStageCloses.removeValue(forKey: paneId)
            mediaStageDrivers.removeValue(forKey: paneId)
            mediaStageTasks.removeValue(forKey: paneId)?.forEach { $0.cancel() }
            mediaStageSnapshots.removeValue(forKey: paneId)
            mediaDrainStates.removeValue(forKey: paneId)
            mediaStageWatermarks.removeValue(forKey: paneId)
            sequenceOpenedPaneIds.remove(paneId)
            mediaParticipants.removeValue(forKey: paneId)
            retiringMediaParticipants.removeValue(forKey: paneId)
        }
        return errors
    }

    private func drainSubtreeResources(
        paneIds: [String],
        viewSessionIds: [String],
        mediaPaneIds: [String]
    ) async {
        let errors = await closeMediaStages(Set(mediaPaneIds))
        for error in errors { recordError(UiError(code: .internal, message: error)) }

        for sessionId in viewSessionIds {
            pendingSearchExits.remove(sessionId)
            inFlightViewOpens.removeValue(forKey: sessionId)?.cancel()
            if let driver = viewDrivers.removeValue(forKey: sessionId) {
                _ = try? await driver.close()
            }
            viewTasks.removeValue(forKey: sessionId)?.forEach { $0.cancel() }
            viewSnapshots.removeValue(forKey: sessionId)
            viewWatermarks.removeValue(forKey: sessionId)
        }

        for paneId in paneIds {
            await clearGalleryThumbnailViewport(paneId: paneId)
            if let driver = inspectorDrivers.removeValue(forKey: paneId) {
                _ = try? await driver.close()
            }
            inspectorTasks.removeValue(forKey: paneId)?.cancel()
            inspectorSnapshots.removeValue(forKey: paneId)
            inspectorWatermarks.removeValue(forKey: paneId)
        }
    }

    /// Cooperative shutdown sequence invoked by Catalyst `⌘Q` Quit Trove or teardown (3A-P0-2, 3A-P0-4, 3A-P0-6):
    /// Retains ONE shared `closeTask` so concurrent/repeated calls join the same drain and receive the REAL `UiCloseReport`.
    func closeAll() async -> UiCloseReport {
        if let existing = closeTask {
            return await existing.value
        }
        let task = Task<UiCloseReport, Never> { @MainActor in
            await self.performCloseAll()
        }
        closeTask = task
        let report = await task.value
        if !isClosed { closeTask = nil }
        return report
    }

    private func performCloseAll() async -> UiCloseReport {
        var errors: [String] = []

        // Finish admitted saves and let Rust retain unresolved editor commands before export.
        // A failed checkpoint must leave the app and its ledger available for another attempt.
        if pendingEditorOperations > 0 {
            await withCheckedContinuation { editorDrain = $0 }
        }
        let editor = presentedEditorDriver
        for invalidate in Array(activeViewEditorInvalidators.values) {
            await invalidate()
        }
        // Dismissal can already be closing the editor. Join Rust's shared close report.
        if let editor {
            do {
                let report = try await editor.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("viewEditor: \(error.localizedDescription)")
            }
        }
        do {
            try writePendingSaveAsLedger()
        } catch {
            lastErrorMessage = error.localizedDescription
            return UiCloseReport(clean: false, errors: errors + [error.localizedDescription])
        }

        // Stop new decodes but keep release and result-handshake tasks alive through close.
        await workspaceCleanup?.value
        await workspaceWorkTask?.value
        for (id, task) in activeThumbnailTasks where deliveredThumbnailReplies[id] == nil { task.cancel() }
        await reconcileThumbnails()

        let stageIds = Set(mediaStageDrivers.keys).union(retiringMediaParticipants.keys)
            .union(mediaParticipants.compactMap { $0.value.value == nil ? nil : $0.key })
        errors.append(contentsOf: await closeMediaStages(stageIds))
        isClosed = true

        #if TROVE_UI_SMOKE
        // Closing the workspace can also drain the action center.
        await finishSmokeRecording()
        #endif

        // 3. Close workspace, view, inspector, thumbnail, action center, connection drivers.
        do {
            let closeJson = try UiJson.encode(WorkspaceIntent.closeWorkspace)
            if let closing = try? await workspaceDriver.dispatchJson(intentJson: closeJson) {
                applyWorkspaceEnvelope(closing)
            }
            await workspaceWorkTask?.value
            let wsReport = try await workspaceDriver.close()
            if !wsReport.clean { errors.append(contentsOf: wsReport.errors) }
        } catch {
            errors.append("workspace: \(error.localizedDescription)")
        }

        for (_, task) in inFlightViewOpens {
            task.cancel()
        }
        inFlightViewOpens.removeAll()

        for (sessionId, driver) in viewDrivers {
            do {
                let report = try await driver.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("view[\(sessionId)]: \(error.localizedDescription)")
            }
        }
        viewDrivers.removeAll()
        viewTasks.values.flatMap { $0 }.forEach { $0.cancel() }
        viewTasks.removeAll()

        for (paneId, driver) in inspectorDrivers {
            do {
                let report = try await driver.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("inspector[\(paneId)]: \(error.localizedDescription)")
            }
        }
        inspectorDrivers.removeAll()
        inspectorTasks.values.forEach { $0.cancel() }
        inspectorTasks.removeAll()

        do {
            for task in Array(activeThumbnailTasks.values) { await task.value }
            let report = try await thumbnailsDriver.close()
            for task in Array(activeThumbnailTasks.values) { await task.value }
            if !report.clean { errors.append(contentsOf: report.errors) }
            if !stagedThumbnails.isEmpty || !adoptedThumbnails.isEmpty || !deliveredThumbnailReplies.isEmpty {
                errors.append("Thumbnail ownership is unresolved at close")
            }
            stagedThumbnails.removeAll()
            adoptedThumbnails.removeAll()
            for key in Array(visibleLeaseByKey.keys) { removeVisibleThumbnail(key) }
        } catch {
            errors.append("thumbnails: \(error.localizedDescription)")
        }

        do {
            let report = try await actionCenterDriver.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        } catch {
            errors.append("actionCenter: \(error.localizedDescription)")
        }

        do {
            let report = try await connectionDriver.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        } catch {
            errors.append("connection: \(error.localizedDescription)")
        }

        if let coordinatorDriver {
            do {
                let report = try await coordinatorDriver.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("coordinator: \(error.localizedDescription)")
            }
        }

        // Stop management observation streams WITHOUT cancelling running backend jobs!
        let (mgmt, pairedMgmtCloser) = detachManagementStateLocked()
        if let mgmt {
            do {
                let report = try await mgmt.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("management: \(error.localizedDescription)")
            }
        }

        for task in Array(submittedWorkspaceReplies.keys) {
            if (try? workspaceDriver.workDisposition(task: task.native)) == .retired {
                submittedWorkspaceReplies.removeValue(forKey: task)
            }
        }
        if !submittedMediaReplies.isEmpty || !submittedWorkspaceReplies.isEmpty {
            errors.append("Native work receipts remain unacknowledged")
        }
        thumbnailStreams.forEach { $0.cancel() }
        thumbnailStreams.removeAll()
        coreTasks.forEach { $0.cancel() }
        coreTasks.removeAll()

        // 4. Close TroveUiApp and all owned / auxiliary TroveLibrary handles (reporting ALL close errors, P1-10!).
        do {
            let appReport = try await appDriver.close()
            if !appReport.clean { errors.append(contentsOf: appReport.errors) }
        } catch {
            errors.append("uiApp: \(error.localizedDescription)")
        }

        remoteSyncLibrary = nil
        attachedRemoteSyncEndpointKey = nil
        attachedManagementPairedEndpointKey = nil
        if let remoteCloser = auxiliaryRemoteSyncCloser {
            auxiliaryRemoteSyncCloser = nil
            do {
                let outcome = try await remoteCloser.closeAuxiliaryLibrary()
                if let first = outcome.firstError {
                    errors.append("remoteSyncLibrary: \(first)")
                }
                for cleanupErr in outcome.cleanupErrors {
                    errors.append("remoteSyncLibraryCleanup: \(cleanupErr)")
                }
            } catch {
                errors.append("remoteSyncLibrary: \(error.localizedDescription)")
            }
        }
        if let pairedMgmtCloser {
            do {
                let outcome = try await pairedMgmtCloser.closeAuxiliaryLibrary()
                if let first = outcome.firstError {
                    errors.append("managementPairedLibrary: \(first)")
                }
                for cleanupErr in outcome.cleanupErrors {
                    errors.append("managementPairedLibraryCleanup: \(cleanupErr)")
                }
            } catch {
                errors.append("managementPairedLibrary: \(error.localizedDescription)")
            }
        }

        if let library {
            do {
                let libReport = try await library.close()
                #if TROVE_UI_SMOKE
                SmokeLaunch.current?.save("library", [
                    "library_clean": libReport.firstError == nil && libReport.cleanupErrors.isEmpty
                        && libReport.mediaDrained && libReport.cacheClosed
                        && libReport.clientLocalDrained && libReport.hostClosed == true,
                    "ack": libReport.clientCleanupAcknowledged,
                ])
                #endif
                if let first = libReport.firstError {
                    errors.append("library: \(first)")
                }
                for cleanupErr in libReport.cleanupErrors {
                    errors.append("libraryCleanup: \(cleanupErr)")
                }
            } catch {
                errors.append("library: \(error.localizedDescription)")
            }
        }

        return UiCloseReport(clean: errors.isEmpty, errors: errors)
    }

    func presentExternalError(_ error: Error) {
        recordError(error)
    }

    private func recordError(_ error: Error) {
        let message = error.localizedDescription
        lastErrorMessage = message
        onErrorPresented?(message)
    }
}

#if TROVE_UI_SMOKE
extension UiHostController {
    // Read full snapshots from the drivers behind the visible pane. Stream envelopes can be deltas.
    func observeSmokeWindow() {
        guard let launch = SmokeLaunch.current, smokeRecordingStart == nil else { return }
        guard let workspace = workspaceDriver as? TroveUiWorkspace,
              let actions = actionCenterDriver as? TroveUiActionCenter,
              launch.workspace == launchConfiguration?.workspaceId else {
            launch.save("error", ["reason": "Missing live smoke drivers"])
            return
        }
        let start = Task { @MainActor in
            do {
                let fixture = try String(contentsOf: launch.root.appendingPathComponent("fixture.json"), encoding: .utf8)
                try await actions.startUiSmokeRecording(workspace: workspace, fixtureJson: fixture)
                return true
            } catch {
                launch.save("error", ["reason": "Action recording start failed: \(error)"])
                return false
            }
        }
        smokeRecordingStart = start
        coreTasks.append(Task { @MainActor [weak self] in
            guard await start.value else { return }
            var previous: String?
            while let self, !self.isClosed, !Task.isCancelled {
                do {
                    let facts = try self.smokeSnapshot()
                    if let facts, facts != previous {
                        launch.save("facts", ["rust": try JSONSerialization.jsonObject(with: Data(facts.utf8))])
                        previous = facts
                    } else if facts == nil, previous != nil {
                        launch.save("facts", ["rust": NSNull()])
                        previous = nil
                    }
                } catch {
                    launch.save("error", ["reason": String(describing: error)])
                    return
                }
                try? await Task.sleep(for: .milliseconds(80))
            }
        })
    }

    private func finishSmokeRecording() async {
        guard let launch = SmokeLaunch.current, let start = smokeRecordingStart,
              await start.value, let actions = actionCenterDriver as? TroveUiActionCenter else { return }
        do {
            let bytes = try await actions.finishUiSmokeRecording()
            let output = launch.root.appendingPathComponent("launch-\(launch.launch).rst4")
            try Data(bytes).write(to: output, options: .atomic)
        } catch {
            // Keep the first observation failure and the actual close report independent.
            launch.save("recording-error", ["reason": String(describing: error)])
        }
    }

    private func smokeSnapshot() throws -> String? {
        guard let library, permissionsInitialized, !isReadOnlyEnforced,
              connectionSnapshot?.phase == .connected, let workspace = workspaceSnapshot,
              workspace.workspaceId == launchConfiguration?.workspaceId, workspace.activeFixedEntry == nil,
              let pane = workspace.focusedPaneId,
              let session = workspace.activeTab?.root.findPane(pane)?.viewState?.sessionId,
              let view = viewDrivers[session] else { return nil }
        return try library.uiSmokeObserveJson(
            viewJson: view.snapshot().json,
            inspectorJson: inspectorDrivers[pane]?.snapshot().json ?? "null",
            actionsJson: actionCenterDriver.snapshot().json
        )
    }
}
#endif
