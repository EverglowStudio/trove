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

    /// Derives the isolated workspace SQLite DB path under `storeDir` from Rust's canonical
    /// `(backing_identity, workspace_id)` scope so distinct libraries sharing a `workspaceId`
    /// never collide or cross-hydrate (P0-01).
    func workspaceStorePath(for library: TroveLibrary) throws -> String {
        try library.defaultWorkspaceDbPath(baseDir: storeDir)
    }

    /// Derives the isolated workspace SQLite DB path under `storeDir` from Rust's canonical
    /// `(backing_identity, workspace_id)` scope via `TroveUiApp` (P0-01).
    func workspaceStorePath(for app: TroveUiApp) throws -> String {
        try app.defaultWorkspaceDbPath(baseDir: storeDir)
    }

    /// Derives the isolated client-state (command-journal) SQLite DB path under `storeDir`
    /// from Rust's canonical `(backing_identity, workspace_id)` scope (P0-01).
    func clientStateStorePath(for library: TroveLibrary) throws -> String {
        try library.defaultClientStateDbPath(baseDir: storeDir)
    }

    /// Derives the isolated client-state (command-journal) SQLite DB path under `storeDir`
    /// from Rust's canonical `(backing_identity, workspace_id)` scope via `TroveUiApp` (P0-01).
    func clientStateStorePath(for app: TroveUiApp) throws -> String {
        try app.defaultClientStateDbPath(baseDir: storeDir)
    }

    /// Scoped fallback workspace SQLite DB path strictly for non-FFI test doubles (never used
    /// when a real `TroveLibrary` or `TroveUiApp` is present). Binds backing target identity
    /// together with `workspaceId` so distinct targets never collide on `workspaceId` alone.
    func fallbackScopedWorkspaceStorePath(scopeDiscriminator: String? = nil) -> String {
        let backing = scopeDiscriminator
            ?? libraryRoot
            ?? platformSock
            ?? pairingId
            ?? nodeId
        let digest = Self.fnv1a64Hex("\(backing)\0\(workspaceId)")
        return URL(fileURLWithPath: storeDir, isDirectory: true)
            .appendingPathComponent("workspace-\(Self.sanitizedCachePathSegment(workspaceId))-\(digest).sqlite")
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
    func openMediaSequenceFromWorkspace(_ sequence: MediaSequence, groupIndex: Int, memberIndex: Int, tabId: String) async
    func detachProtectedMediaForAuthRevocation()
    func receiveMediaDrainProgress(pendingWork: [PendingMediaStageWork])
    func beginMediaClose()
    func finishMediaClose() -> [String]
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

/// Monotonic `(instanceId, revision)` watermark rejecting out-of-order or stale snapshot envelopes.
struct EnvelopeWatermark: Sendable, Equatable {
    private(set) var instanceId: String = ""
    private(set) var generation: UInt64 = 0
    private(set) var revision: UInt64 = 0
    private(set) var hasReceived: Bool = false

    mutating func shouldAcceptRows(_ envelope: UiSnapshotEnvelope) -> Bool {
        shouldAccept(envelope)
    }

    mutating func shouldAccept(_ envelope: UiSnapshotEnvelope) -> Bool {
        if !hasReceived {
            hasReceived = true
            instanceId = envelope.instanceId
            generation = envelope.generation
            revision = envelope.revision
            return true
        }
        if !envelope.instanceId.isEmpty, envelope.instanceId != instanceId {
            instanceId = envelope.instanceId
            generation = envelope.generation
            revision = envelope.revision
            return true
        }
        if envelope.generation < generation {
            return false
        }
        if envelope.revision <= revision {
            return false
        }
        generation = envelope.generation
        revision = envelope.revision
        return true
    }
}

/// Coordinates async dispatch callers with ordered `observe*` stream delivery without
/// ever deriving UI state from `dispatch_*` return values.
@MainActor
private final class StreamRevisionBarrier {
    private struct Waiter {
        let instanceId: String
        let targetRevision: UInt64
        let continuation: CheckedContinuation<Void, Never>
    }

    private var waiters: [String: [Waiter]] = [:]
    private var deliveredRevision: [String: (instanceId: String, revision: UInt64)] = [:]

    private func isSatisfied(
        streamKey: String,
        decision: UiDispatchDecisionWire,
        watermark: EnvelopeWatermark
    ) -> Bool {
        if watermark.hasReceived,
           (decision.instanceId.isEmpty || watermark.instanceId.isEmpty || watermark.instanceId == decision.instanceId),
           watermark.revision >= decision.revision
        {
            return true
        }
        if let delivered = deliveredRevision[streamKey],
           (decision.instanceId.isEmpty || delivered.instanceId.isEmpty || delivered.instanceId == decision.instanceId),
           delivered.revision >= decision.revision
        {
            return true
        }
        return false
    }

    func awaitDecision(
        streamKey: String,
        decisionJson: String,
        currentWatermark: () -> EnvelopeWatermark
    ) async {
        guard let decision = try? UiJson.decode(UiDispatchDecisionWire.self, from: decisionJson) else {
            return
        }
        if decision.admission != "applied" {
            return
        }
        if isSatisfied(streamKey: streamKey, decision: decision, watermark: currentWatermark()) {
            return
        }
        await withCheckedContinuation { continuation in
            if isSatisfied(streamKey: streamKey, decision: decision, watermark: currentWatermark()) {
                continuation.resume()
                return
            }
            waiters[streamKey, default: []].append(Waiter(
                instanceId: decision.instanceId,
                targetRevision: decision.revision,
                continuation: continuation
            ))
        }
    }

    func notify(streamKey: String, envelope: UiSnapshotEnvelope) {
        if let prev = deliveredRevision[streamKey] {
            if !envelope.instanceId.isEmpty && !prev.instanceId.isEmpty && envelope.instanceId != prev.instanceId {
                deliveredRevision[streamKey] = (envelope.instanceId, envelope.revision)
            } else if envelope.revision > prev.revision {
                deliveredRevision[streamKey] = (envelope.instanceId.isEmpty ? prev.instanceId : envelope.instanceId, envelope.revision)
            }
        } else {
            deliveredRevision[streamKey] = (envelope.instanceId, envelope.revision)
        }
        guard let list = waiters[streamKey], !list.isEmpty else { return }
        var remaining: [Waiter] = []
        for waiter in list {
            let instanceRotated = !envelope.instanceId.isEmpty
                && !waiter.instanceId.isEmpty
                && envelope.instanceId != waiter.instanceId
            if instanceRotated || envelope.revision >= waiter.targetRevision {
                waiter.continuation.resume()
            } else {
                remaining.append(waiter)
            }
        }
        if remaining.isEmpty {
            waiters.removeValue(forKey: streamKey)
        } else {
            waiters[streamKey] = remaining
        }
    }

    func finish(streamKey: String) {
        deliveredRevision.removeValue(forKey: streamKey)
        guard let list = waiters.removeValue(forKey: streamKey) else { return }
        for waiter in list {
            waiter.continuation.resume()
        }
    }

    func finishAll() {
        deliveredRevision.removeAll()
        let all = waiters
        waiters.removeAll()
        for list in all.values {
            for waiter in list {
                waiter.continuation.resume()
            }
        }
    }
}

enum UiHostError: Error, LocalizedError, Sendable {
    case managementUnavailable
    case viewEditorUnavailable
    case alreadyClosed
    case localLibraryDisconnected

    var errorDescription: String? {
        switch self {
        case .managementUnavailable:
            return "Management sessions require a live TroveUiApp connection."
        case .viewEditorUnavailable:
            return "View editor requires a live TroveUiApp connection."
        case .localLibraryDisconnected:
            return "Library disconnected. Reconnect in Connection Settings."
        case .alreadyClosed:
            return "UiHostController has already been closed."
        }
    }
}

/// Keep the original close receipt independent of any subsequent launch decision.
struct WorkspaceCloseResult: Sendable {
    let report: UiCloseReport
    private let interruptedCoverReadsOnly: Bool

    init(errors: [String], library: LibraryCloseReport? = nil) {
        interruptedCoverReadsOnly = errors.isEmpty && library?.interruptedCoverReadsOnly == true
        var allErrors = errors
        if let first = library?.firstError {
            allErrors.append("library: \(first)")
        }
        for error in library?.cleanupErrors ?? [] {
            allErrors.append("libraryCleanup: \(error)")
        }
        report = UiCloseReport(clean: allErrors.isEmpty, errors: allErrors)
    }

    func permitsLaunch(_ config: TroveLaunchConfiguration, confirmedReconnectFrom original: TroveLaunchConfiguration?) -> Bool {
        if report.clean { return true }
        guard interruptedCoverReadsOnly, let original else { return false }
        return original.supportsLocalServiceReconnect && original == config
    }
}

/// Central `@MainActor` coordinator bridging a single required Rust `TroveUiCoordinatorHandle`
/// and pure UIKit controllers. Owns NO business state or layout math: it consumes canonical
/// ordered `UiSnapshotEnvelope` streams, dispatches typed JSON intents receiving pure
/// `UiDispatchDecision` acknowledgements, settles real 4-tuple host directives, and awaits
/// one unidirectional coordinator `close()` barrier.
@MainActor
final class UiHostController {
    let appDriver: any UiAppDriver
    let library: TroveLibrary?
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
    let uiApp: TroveUiApp?
    let launchConfiguration: TroveLaunchConfiguration?

    /// Single required Rust coordinator root owning Workspace, Connection, ActionCenter,
    /// Thumbnails, and all reconciled View / Inspector / MediaStage panes.
    let coordinatorDriver: any UiCoordinatorDriver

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
    private var closeTask: Task<WorkspaceCloseResult, Never>?
    var isClosingWorkspace: Bool { closeTask != nil }
    private var isClosingCoordinator = false
    private var mediaCloseRaceContinuation: CheckedContinuation<UiCloseReport, Never>?
    private var pendingMediaCloseInterruption: UiCloseReport?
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

    /// Timeout used by toolbar `saveViewAsNew` before pausing to let Rust's SQLite journal retain the command (F03).
    var toolbarSaveAsTimeout: Duration = .seconds(5)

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

    /// Optional injectable thumbnail decoder for tests (production decodes via `TroveLibrary.openThumbnailTarget` + `AppleImagePipeline`).
    var thumbnailDecoder: (@Sendable (ThumbnailRequest) async throws -> (CGImage, UInt64))?

    /// Whether the current workspace/user is permitted to publish Finder directory mounts in the View Editor.
    var canPublishMounts: Bool = false

    /// Ordered execution log of workspace audio/playback work directives (verified in tests for B04).
    private(set) var audioEventLog: [AudioDirectiveEvent] = []

    // Coordinator-managed per-pane observation streams and snapshots.
    private struct ObservedPaneStream {
        let instanceId: String
        var sessionId: String?
        let tasks: [Task<Void, Never>]
    }

    private var observedViewPanes: [String: ObservedPaneStream] = [:]
    private var paneIdByViewSessionId: [String: String] = [:]
    private var viewSessionIdByPaneId: [String: String] = [:]
    private var viewSnapshots: [String: ViewSnapshot] = [:]
    private var pendingSearchExits: Set<String> = []
    private var viewWatermarks: [String: EnvelopeWatermark] = [:]
    private var appliedColumnPrefsSessions: Set<String> = []

    private var observedInspectorPanes: [String: ObservedPaneStream] = [:]
    private var inspectorSnapshots: [String: InspectorSnapshot] = [:]
    private var inspectorWatermarks: [String: EnvelopeWatermark] = [:]

    private var memoryWarning: AnyCancellable?
    var disableImagePrefetchForTesting = false
    private struct MediaDrainState {
        var closePhase: MediaStageClosePhase = .idle
        var hasPendingDrainWork: Bool = false
        var backendCloseSubmitted: Bool = false
    }

    private var observedMediaPanes: [String: ObservedPaneStream] = [:]
    private var mediaStageSnapshots: [String: MediaStageSnapshot] = [:]
    private var mediaDrainStates: [String: MediaDrainState] = [:]
    private var mediaStageWatermarks: [String: EnvelopeWatermark] = [:]

    private var mediaParticipants: [String: WeakMediaParticipant] = [:]
    /// Strongly retains retiring media stage controllers until Rust's coordinator drain completes (3A-P0-2).
    private var retiringMediaParticipants: [String: any MediaStageDrainParticipant] = [:]

    private let paneReconcileLock = MainActorAsyncLock()
    private var pendingReconcileTask: Task<Void, Never>?
    private var inFlightViewEnsureTasks: [String: Task<ViewSnapshot?, Error>] = [:]
    private let revisionBarrier = StreamRevisionBarrier()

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

    private var coordinatorStreamTasks: [Task<Void, Never>] = []
    private var workspaceStreamTasks: [Task<Void, Never>] = []
    private var actionCenterStreamTasks: [Task<Void, Never>] = []
    private var connectionStreamTasks: [Task<Void, Never>] = []
    private var thumbnailStreams: [Task<Void, Never>] = []
    private var coreTasks: [Task<Void, Never>] = []
    #if TROVE_UI_SMOKE
    private var smokeRecording: SmokeLaunch?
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
        coordinatorDriver: any UiCoordinatorDriver,
        library: TroveLibrary? = nil,
        uiApp: TroveUiApp? = nil,
        launchConfiguration: TroveLaunchConfiguration? = nil,
        deferConnectionBootstrap: Bool = false,
        reconcileDuringInit: Bool = true,
        deferThumbnailStream: Bool = false
    ) {
        self.appDriver = appDriver
        self.coordinatorDriver = coordinatorDriver
        self.library = library
        self.uiApp = uiApp
        self.launchConfiguration = launchConfiguration

        memoryWarning = NotificationCenter.default.publisher(for: UIApplication.didReceiveMemoryWarningNotification)
            .sink { [weak self] _ in
                Task { @MainActor in self?.discardAdjacentImages() }
            }
        bootstrapInitialSnapshots()

        if deferConnectionBootstrap {
            // Async factories (`open`, `initializeLocal`, `connectDaemon`, `openExisting`, `openDefaultOrConfigured`)
            // explicitly await `completeInitialBootstrap()` so `readOnlyCeiling` and management auth are
            // enforced on Rust BEFORE starting connection streams or running any reconciliation (P0-1)!
            permissionsInitialized = false
        } else if launchConfiguration?.readOnlyCeiling == true {
            permissionsInitialized = false
            coreTasks.append(Task { @MainActor [weak self] in
                await self?.completeInitialBootstrap(reloadCatalog: false)
            })
        } else {
            permissionsInitialized = true
            startCoreStreamsOnce(includeThumbnails: !deferThumbnailStream)
            if reconcileDuringInit {
                coreTasks.append(Task { @MainActor [weak self] in
                    await self?.reconcileAndSyncPanes()
                    await self?.verifyInitialConnectionIfNeeded()
                })
            } else {
                coreTasks.append(Task { @MainActor [weak self] in
                    await self?.verifyInitialConnectionIfNeeded()
                })
            }
        }
    }

    private static func isolatedFallbackWorkspaceStorePath(workspaceId: String) throws -> String {
        let dir = FileManager.default.temporaryDirectory
            .appendingPathComponent("trove-coordinator-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        return dir.appendingPathComponent("workspace-\(workspaceId).sqlite").path
    }

    /// Opens a single required `TroveUiCoordinatorHandle` backed by an isolated SQLite
    /// `workspaceStorePath` (NEVER `nil`), attaches canonical ordered streams, and reconciles
    /// initial child panes.
    static func open(
        appDriver: any UiAppDriver,
        library: TroveLibrary? = nil,
        uiApp: TroveUiApp? = nil,
        launchConfiguration: TroveLaunchConfiguration? = nil,
        persistedWorkspaceJson: String? = nil,
        workspaceStorePath: String? = nil,
        deferConnectionBootstrap: Bool = false
    ) async throws -> UiHostController {
        let workspaceId = launchConfiguration?.workspaceId ?? "default"
        let effectiveStorePath: String
        if let explicit = workspaceStorePath, !explicit.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            effectiveStorePath = explicit
        } else if let cfg = launchConfiguration {
            if let library {
                effectiveStorePath = try cfg.workspaceStorePath(for: library)
            } else if let uiApp {
                effectiveStorePath = try cfg.workspaceStorePath(for: uiApp)
            } else if let derived = try appDriver.resolveDefaultWorkspaceDbPath(baseDir: cfg.storeDir) {
                effectiveStorePath = derived
            } else {
                effectiveStorePath = cfg.fallbackScopedWorkspaceStorePath()
            }
        } else {
            effectiveStorePath = try isolatedFallbackWorkspaceStorePath(workspaceId: workspaceId)
        }
        let parentDir = URL(fileURLWithPath: effectiveStorePath).deletingLastPathComponent().path
        try FileManager.default.createDirectory(atPath: parentDir, withIntermediateDirectories: true)

        let coordinator = try await appDriver.openCoordinatorDriver(
            persistedWorkspaceJson: persistedWorkspaceJson,
            workspaceStorePath: effectiveStorePath
        )
        let controller = UiHostController(
            appDriver: appDriver,
            coordinatorDriver: coordinator,
            library: library,
            uiApp: uiApp,
            launchConfiguration: launchConfiguration,
            deferConnectionBootstrap: deferConnectionBootstrap,
            reconcileDuringInit: false,
            deferThumbnailStream: true
        )
        if !deferConnectionBootstrap && launchConfiguration?.readOnlyCeiling != true {
            await controller.reconcileAndSyncPanes()
            controller.attachThumbnailsStream(observed: nil)
        }
        return controller
    }

    private func startCoreStreamsOnce(includeThumbnails: Bool = true) {
        guard !coreStreamsStarted else { return }
        coreStreamsStarted = true
        startCoreStreams(includeThumbnails: includeThumbnails)
    }

    /// Applies launch-time read-only & management authorization ceilings on Rust BEFORE starting
    /// connection streams, reconciling panes, verifying connection, or running reconciliation (P0-1).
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
        await reconcileAndSyncPanes()
        await bindOnlineMedia()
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
        let commandStorePath = try configuration.clientStateStorePath(for: library)
        let workspaceStorePath = try configuration.workspaceStorePath(for: library)
        let uiApp = try TroveUiApp.fromLibrary(
            library: library,
            nodeId: configuration.nodeId,
            commandStorePath: commandStorePath
        )
        let controller = try await UiHostController.open(
            appDriver: uiApp,
            library: library,
            uiApp: uiApp,
            launchConfiguration: configuration,
            workspaceStorePath: workspaceStorePath,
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
        let commandStorePath = try configuration.clientStateStorePath(for: library)
        let workspaceStorePath = try configuration.workspaceStorePath(for: library)
        let uiApp = try TroveUiApp.fromLibrary(
            library: library,
            nodeId: configuration.nodeId,
            commandStorePath: commandStorePath
        )
        let controller = try await UiHostController.open(
            appDriver: uiApp,
            library: library,
            uiApp: uiApp,
            launchConfiguration: configuration,
            workspaceStorePath: workspaceStorePath,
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
        let commandStorePath = try configuration.clientStateStorePath(for: library)
        let workspaceStorePath = try configuration.workspaceStorePath(for: library)
        let uiApp = try TroveUiApp.fromLibrary(
            library: library,
            nodeId: configuration.nodeId,
            commandStorePath: commandStorePath
        )
        let controller = try await UiHostController.open(
            appDriver: uiApp,
            library: library,
            uiApp: uiApp,
            launchConfiguration: configuration,
            workspaceStorePath: workspaceStorePath,
            deferConnectionBootstrap: true
        )
        #if TROVE_UI_SMOKE
        // Connection verification publishes facts. Start recording while their cursors are still zero.
        await controller.startSmokeRecording()
        #endif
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

    /// Converts a Rust `source_item_id` (which uses `"builtin:<alias>"` for unpersisted built-in views)
    /// into the canonical openable view reference accepted by `ViewReference::parse` (P1-3).
    static func openableViewReference(fromLedgerSourceKey raw: String) -> String {
        let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed.hasPrefix("builtin:") {
            return String(trimmed.dropFirst("builtin:".count))
        }
        return trimmed
    }

    // MARK: - Initial Snapshot Bootstrap & Core Coordinator Stream Loops

    private func bootstrapInitialSnapshots() {
        if let env = try? coordinatorDriver.workspaceSnapshotEnvelope() {
            applyWorkspaceEnvelope(env)
        }
        if let env = try? coordinatorDriver.actionCenterSnapshotEnvelope() {
            applyActionCenterEnvelope(env)
        }
        if let env = try? coordinatorDriver.connectionSnapshotEnvelope() {
            applyConnectionEnvelope(env)
        }
        if let env = try? coordinatorDriver.thumbnailsSnapshotEnvelope() {
            applyThumbnailEnvelope(env)
        }
        _ = refreshTargetStatus()
    }

    private func startCoreStreams(includeThumbnails: Bool = true) {
        attachCoordinatorStream()
        attachWorkspaceStream(observed: nil)
        attachActionCenterStream(observed: nil)
        attachConnectionStream(observed: nil)
        if launchConfiguration?.supportsLocalServiceReconnect == true, let library {
            // The primary library watch can lose authorization before another pane reads.
            coreTasks.append(Task { @MainActor [weak self] in
                do {
                    for try await state in library.states() {
                        guard let self, !Task.isCancelled, self.closeTask == nil else { return }
                        if state.closing || state.closed, case .PermissionDenied? = state.error {
                            await self.revokeLocalLibraryAccess()
                            return
                        }
                    }
                } catch {
                    if !Task.isCancelled, self?.closeTask == nil { self?.recordError(error) }
                }
            })
        }
        if includeThumbnails {
            attachThumbnailsStream(observed: nil)
        }
    }

    private func attachCoordinatorStream() {
        coordinatorStreamTasks.forEach { $0.cancel() }
        coordinatorStreamTasks.removeAll()
        guard let observed = try? coordinatorDriver.observeCoordinatorStream(),
              let updates = try? observed.updates()
        else { return }
        let task = Task { @MainActor [weak self] in
            do {
                for try await _ in updates {
                    guard let self, !Task.isCancelled else { break }
                    self.scheduleReconcilePanes()
                }
            } catch {}
        }
        coordinatorStreamTasks = [task]
    }

    private func attachWorkspaceStream(observed existing: (any UiObservedStreamDriver)?) {
        workspaceStreamTasks.forEach { $0.cancel() }
        workspaceStreamTasks.removeAll()
        let observed: any UiObservedStreamDriver
        if let existing {
            observed = existing
        } else {
            guard let fresh = try? coordinatorDriver.observeWorkspaceStream() else { return }
            observed = fresh
        }
        let instanceId = observed.instanceId()
        applyWorkspaceEnvelope(observed.initialEnvelope())
        var tasks: [Task<Void, Never>] = []
        if let updates = try? observed.updates() {
            tasks.append(Task { @MainActor [weak self] in
                defer { self?.revisionBarrier.finish(streamKey: "workspace") }
                do {
                    for try await envelope in updates {
                        guard let self, !Task.isCancelled else { break }
                        self.applyWorkspaceEnvelope(envelope)
                    }
                } catch {}
            })
        }
        if let facts = try? observed.facts() {
            tasks.append(Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled else { break }
                        await self.handleWorkspaceFact(fact, expectedInstanceId: instanceId)
                    }
                } catch {}
            })
        }
        workspaceStreamTasks = tasks
    }

    private func attachActionCenterStream(observed existing: (any UiObservedStreamDriver)?) {
        actionCenterStreamTasks.forEach { $0.cancel() }
        actionCenterStreamTasks.removeAll()
        let observed: any UiObservedStreamDriver
        if let existing {
            observed = existing
        } else {
            guard let fresh = try? coordinatorDriver.observeActionCenterStream() else { return }
            observed = fresh
        }
        let instanceId = observed.instanceId()
        applyActionCenterEnvelope(observed.initialEnvelope())
        var tasks: [Task<Void, Never>] = []
        if let updates = try? observed.updates() {
            tasks.append(Task { @MainActor [weak self] in
                defer { self?.revisionBarrier.finish(streamKey: "actionCenter") }
                do {
                    for try await envelope in updates {
                        guard let self, !Task.isCancelled else { break }
                        self.applyActionCenterEnvelope(envelope)
                    }
                } catch {}
            })
        }
        if let facts = try? observed.facts() {
            tasks.append(Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled else { break }
                        await self.handleActionCenterFact(fact, expectedInstanceId: instanceId)
                    }
                } catch {}
            })
        }
        actionCenterStreamTasks = tasks
    }

    private func attachConnectionStream(observed existing: (any UiObservedStreamDriver)?) {
        connectionStreamTasks.forEach { $0.cancel() }
        connectionStreamTasks.removeAll()
        let observed: any UiObservedStreamDriver
        if let existing {
            observed = existing
        } else {
            guard let fresh = try? coordinatorDriver.observeConnectionStream() else { return }
            observed = fresh
        }
        let instanceId = observed.instanceId()
        applyConnectionEnvelope(observed.initialEnvelope())
        var tasks: [Task<Void, Never>] = []
        if let updates = try? observed.updates() {
            tasks.append(Task { @MainActor [weak self] in
                defer { self?.revisionBarrier.finish(streamKey: "connection") }
                do {
                    for try await envelope in updates {
                        guard let self, !Task.isCancelled else { break }
                        self.applyConnectionEnvelope(envelope)
                    }
                } catch {}
            })
        }
        if let facts = try? observed.facts() {
            tasks.append(Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled else { break }
                        await self.handleConnectionFact(fact, expectedInstanceId: instanceId)
                    }
                } catch {}
            })
        }
        connectionStreamTasks = tasks
    }

    private func attachThumbnailsStream(observed existing: (any UiObservedStreamDriver)?) {
        thumbnailStreams.forEach { $0.cancel() }
        thumbnailStreams.removeAll()
        let observed: any UiObservedStreamDriver
        if let existing {
            observed = existing
        } else {
            guard let fresh = try? coordinatorDriver.observeThumbnailsStream() else { return }
            observed = fresh
        }
        let instanceId = observed.instanceId()
        applyThumbnailEnvelope(observed.initialEnvelope())
        var tasks: [Task<Void, Never>] = []
        if let updates = try? observed.updates() {
            tasks.append(Task { @MainActor [weak self] in
                defer { self?.revisionBarrier.finish(streamKey: "thumbnails") }
                guard !Task.isCancelled else { return }
                await self?.reconcileThumbnails()
                do {
                    for try await envelope in updates {
                        guard let self, !Task.isCancelled else { break }
                        self.applyThumbnailEnvelope(envelope)
                    }
                } catch {}
            })
        }
        if let facts = try? observed.facts() {
            tasks.append(Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled else { break }
                        self.handleThumbnailFact(fact, expectedInstanceId: instanceId)
                    }
                } catch {}
            })
        }
        thumbnailStreams = tasks
    }

    // MARK: - Envelope Application (Strict Monotonic `(instanceId, revision)` Guard)

    private func updateViewPaneSessionMappings(from snapshot: WorkspaceSnapshot) {
        var nextPaneBySession: [String: String] = [:]
        var nextSessionByPane: [String: String] = [:]
        for tab in snapshot.tabs.values {
            for pane in tab.root.collectPanes() {
                if let viewState = pane.viewState {
                    nextPaneBySession[viewState.sessionId] = pane.paneId
                    nextSessionByPane[pane.paneId] = viewState.sessionId
                }
            }
        }
        paneIdByViewSessionId = nextPaneBySession
        viewSessionIdByPaneId = nextSessionByPane
    }

    private func paneId(forViewSessionId sessionId: String) -> String? {
        if let mapped = paneIdByViewSessionId[sessionId] {
            return mapped
        }
        if let ws = workspaceSnapshot {
            for tab in ws.tabs.values {
                if let pane = tab.root.collectPanes().first(where: { $0.viewState?.sessionId == sessionId }) {
                    paneIdByViewSessionId[sessionId] = pane.paneId
                    viewSessionIdByPaneId[pane.paneId] = sessionId
                    return pane.paneId
                }
            }
        }
        return nil
    }

    // Workspace membership is published before the Rust pane can be observed.
    // Resolve session identity again after the coordinator finishes reconciling.
    private func activeViewPaneId(for sessionId: String) async throws -> String? {
        if let id = paneId(forViewSessionId: sessionId),
           observedViewPanes[id] != nil || (try? coordinatorDriver.viewPaneInstanceId(paneId: id)) != nil {
            return id
        }
        try await reconcilePaneTopology()
        guard !isClosed, !isAuthorizationRevoked,
              let id = paneId(forViewSessionId: sessionId), observedViewPanes[id] != nil
        else { return nil }
        return id
    }

    private func desiredPaneTopology(from snapshot: WorkspaceSnapshot) -> (views: [String: String], inspectors: Set<String>, media: Set<String>) {
        guard !snapshot.closed else { return ([:], [], []) }
        var views: [String: String] = [:]
        var inspectors = Set<String>()
        var media = Set<String>()
        for tab in snapshot.tabs.values {
            for pane in tab.root.collectPanes() {
                if let viewState = pane.viewState {
                    views[pane.paneId] = viewState.sessionId
                    inspectors.insert(pane.paneId)
                } else if pane.mediaState != nil {
                    media.insert(pane.paneId)
                }
            }
        }
        return (views, inspectors, media)
    }

    private func scheduleReconcilePanes() {
        guard permissionsInitialized, !isClosed, !isAuthorizationRevoked, closeTask == nil else { return }
        guard pendingReconcileTask == nil else { return }
        pendingReconcileTask = Task { @MainActor [weak self] in
            guard let self else { return }
            self.pendingReconcileTask = nil
            await self.reconcileAndSyncPanes()
        }
    }

    private func applyWorkspaceEnvelope(_ envelope: UiSnapshotEnvelope) {
        defer { revisionBarrier.notify(streamKey: "workspace", envelope: envelope) }
        guard workspaceWatermark.shouldAccept(envelope) else {
            return
        }
        guard let decoded = try? UiJson.decode(WorkspaceSnapshot.self, from: envelope.json) else {
            return
        }
        let previous = workspaceSnapshot
        workspaceSnapshot = decoded
        updateViewPaneSessionMappings(from: decoded)
        do {
            pendingWorkspaceWork = try UiJson.decode(WorkspaceDirectives.self, from: envelope.json).pendingWork
            startWorkspaceWork()
        } catch { recordError(error) }
        if let previous, !isClosed {
            let prevMedia = Set(previous.tabs.values.flatMap { $0.root.collectPanes() }.filter { $0.mediaState != nil }.map(\.paneId))
            let nextMedia = decoded.closed ? Set<String>() : Set(decoded.tabs.values.flatMap { $0.root.collectPanes() }.filter { $0.mediaState != nil }.map(\.paneId))
            for removedMediaPane in prevMedia.subtracting(nextMedia) {
                retainMediaParticipantForRetirement(paneId: removedMediaPane)
                retiringMediaParticipants[removedMediaPane]?.beginMediaClose()
            }
        }
        let topo = desiredPaneTopology(from: decoded)
        if Set(topo.views.keys) != Set(observedViewPanes.keys)
            || topo.inspectors != Set(observedInspectorPanes.keys)
            || topo.media != Set(observedMediaPanes.keys)
        {
            scheduleReconcilePanes()
        }
        for observer in workspaceObservers.values {
            observer(decoded)
        }
    }

    private func applyActionCenterEnvelope(_ envelope: UiSnapshotEnvelope) {
        defer { revisionBarrier.notify(streamKey: "actionCenter", envelope: envelope) }
        guard actionCenterWatermark.shouldAccept(envelope) else {
            return
        }
        guard let decoded = try? UiJson.decode(ActionCenterSnapshot.self, from: envelope.json) else {
            return
        }
        actionCenterSnapshot = decoded
        for observer in actionCenterObservers.values {
            observer(decoded)
        }
    }

    private func applyConnectionEnvelope(_ envelope: UiSnapshotEnvelope) {
        defer { revisionBarrier.notify(streamKey: "connection", envelope: envelope) }
        guard connectionWatermark.shouldAccept(envelope) else {
            return
        }
        guard let decoded = try? UiJson.decode(ConnectionSnapshot.self, from: envelope.json) else {
            return
        }
        let previousPhase = connectionSnapshot?.phase
        connectionSnapshot = decoded
        if decoded.phase == .connected, isAuthorizationRevoked, !localLibraryAccessDenied {
            isAuthorizationRevoked = false
        }
        for observer in connectionObservers.values {
            observer(decoded)
        }
        if permissionsInitialized && decoded.phase == .connected && previousPhase != .connected {
            Task { @MainActor [weak self] in
                guard let self, self.connectionSnapshot?.phase == .connected else { return }
                await self.reconcileConnectedActions()
                // P1-01: Strictly receipt-only reconciliation on reconnect (NEVER auto-creates views).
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
        defer { revisionBarrier.notify(streamKey: "thumbnails", envelope: envelope) }
        guard thumbnailWatermark.shouldAccept(envelope) else {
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

    // MARK: - Device-Local List Column Preferences & Rust Column Fitting (Sink 9b)

    private func listColumnPrefsScopeKey(forViewId viewId: String) -> String {
        let wsId = workspaceSnapshot?.workspaceId ?? launchConfiguration?.workspaceId ?? "default"
        return "\(wsId).\(viewId)"
    }

    func saveListColumnPreferences(from snapshot: ViewSnapshot, forViewId viewId: String) async {
        // Search has its own transient columns. Never overwrite the underlying view.
        guard !snapshot.search.isActive else { return }
        let prefs = ListColumnPreferences(columns: snapshot.listColumns.visibleColumns)
        guard !prefs.columns.isEmpty, let json = try? UiJson.encode(prefs) else { return }
        let scopeKey = listColumnPrefsScopeKey(forViewId: viewId)
        try? await appDriver.saveListColumnPreferencesJson(viewKey: scopeKey, prefsJson: json)
    }

    func loadListColumnPreferences(forViewId viewId: String) async -> ListColumnPreferences? {
        let scopeKey = listColumnPrefsScopeKey(forViewId: viewId)
        guard let json = try? await appDriver.loadListColumnPreferencesJson(viewKey: scopeKey) else {
            return nil
        }
        return try? UiJson.decode(ListColumnPreferences.self, from: json)
    }

    /// Fits list column widths deterministically in Rust via `TroveUiCoordinatorHandle.presentationFitListColumnsJson`.
    func fitListColumnsResult(
        columns: [ListColumnSpec],
        paneWidth: Double,
        availableWidth: Double,
        savedWidths: [String: Double] = [:],
        compactBreakpoint: Double = 0
    ) -> ColumnWidthResult? {
        guard !columns.isEmpty else { return nil }
        let trailingReserved = max(0, paneWidth - availableWidth)
        let request = PresentationFitColumnsRequest(
            budget: PresentationColumnWidthBudget(
                viewportWidthPt: paneWidth,
                leadingReservedPt: 0,
                trailingReservedPt: trailingReserved,
                columnGapPt: 0,
                compactBreakpointPt: compactBreakpoint
            ),
            columns: columns.map(PresentationColumnSpec.init(listColumn:)),
            savedWidths: savedWidths
        )
        guard let reqJson = try? UiJson.encode(request),
              let resJson = try? coordinatorDriver.presentationFitListColumnsJson(requestJson: reqJson)
        else { return nil }
        return try? UiJson.decode(ColumnWidthResult.self, from: resJson)
    }

    func fitListColumns(
        columns: [ListColumnSpec],
        paneWidth: Double,
        availableWidth: Double
    ) -> [Double] {
        if let result = fitListColumnsResult(columns: columns, paneWidth: paneWidth, availableWidth: availableWidth),
           result.visibleColumns.count == columns.count
        {
            return result.visibleColumns.map(\.widthPt)
        }
        return columns.map { max($0.minWidth, $0.width) }
    }

    // MARK: - Rust Presentation Projections (`trove_ui::presentation`)

    func humanizeActionLabel(_ actionKey: String) -> PresentationActionLabel {
        if let json = try? coordinatorDriver.presentationHumanizeActionLabelJson(actionKey: actionKey),
           let decoded = try? UiJson.decode(PresentationActionLabel.self, from: json),
           decoded.label != actionKey || !actionKey.contains(".")
        {
            return decoded
        }
        let fallback = InspectorViewController.humanLabel(forFieldKey: actionKey)
        return PresentationActionLabel(
            label: fallback,
            shortLabel: fallback,
            iconToken: "bolt",
            destructive: actionKey.lowercased().contains("clear") || actionKey.lowercased().contains("delete")
        )
    }

    func humanizeFieldLabel(_ fieldKey: String) -> PresentationFieldPresentation {
        if let json = try? coordinatorDriver.presentationHumanizeFieldLabelJson(fieldKey: fieldKey),
           let decoded = try? UiJson.decode(PresentationFieldPresentation.self, from: json)
        {
            if decoded.label != fieldKey || !fieldKey.contains(".") {
                return decoded
            }
        }
        let fallback = InspectorViewController.humanLabel(forFieldKey: fieldKey)
        let redundantKeys: Set<String> = [
            "work.rating100", "work.rating", "rating100", "dir.rating100", "search.rating100", "rating",
        ]
        return PresentationFieldPresentation(
            label: fallback,
            hiddenWhenRedundant: redundantKeys.contains(fieldKey),
            formatHint: .text
        )
    }

    func humanizeRatingDisabledReason(_ reasonCode: String) -> String {
        let result = coordinatorDriver.presentationHumanizeRatingDisabledReason(reasonCode: reasonCode)
        return result.isEmpty ? reasonCode : result
    }

    func humanizeStatusLabel(_ statusKey: String) -> String {
        coordinatorDriver.presentationHumanizeStatusLabel(statusKey: statusKey)
    }

    func formatRating100Label(_ rating100: Int64?) -> String {
        coordinatorDriver.presentationFormatRating100Label(rating100: rating100)
    }

    func sanitizeDisplayText(_ raw: String) -> String {
        coordinatorDriver.presentationSanitizeDisplayText(raw: raw)
    }

    func formatUndoSummary(
        actionKey: String,
        workTitle: String?,
        newRating100: Int64?
    ) -> UndoToastPresentation? {
        guard let json = try? coordinatorDriver.presentationFormatUndoSummaryJson(
            actionKey: actionKey,
            workTitle: workTitle,
            newRating100: newRating100
        ) else {
            return nil
        }
        return try? UiJson.decode(UndoToastPresentation.self, from: json)
    }

    func formatConflictSummary(
        entityTitle: String?,
        reason: String
    ) -> ConflictBannerPresentation? {
        guard let json = try? coordinatorDriver.presentationFormatConflictSummaryJson(
            entityTitle: entityTitle,
            reason: reason
        ) else {
            return nil
        }
        return try? UiJson.decode(ConflictBannerPresentation.self, from: json)
    }

    func quickFilterChips(for sourceKind: ViewSourceKind?) -> [QuickFilterChip] {
        let sourceJson = sourceKind.map { "\"\($0.rawValue)\"" }
        guard let json = try? coordinatorDriver.presentationQuickFilterChipsJson(sourceKindJson: sourceJson),
              let chips = try? UiJson.decode([QuickFilterChip].self, from: json)
        else {
            return []
        }
        return chips
    }

    func applyQuickFilters(
        baseSpec: ViewSpec,
        activeChipIds: [String],
        saveAsTitle: String? = nil,
        nowMs: Int64? = nil
    ) -> ViewSpec? {
        guard let baseJson = try? UiJson.encode(baseSpec),
              let appliedJson = try? coordinatorDriver.presentationApplyQuickFiltersJson(
                  baseSpecJson: baseJson,
                  activeChipIds: activeChipIds,
                  saveAsTitle: saveAsTitle,
                  nowMs: nowMs
              )
        else {
            return nil
        }
        return try? UiJson.decode(ViewSpec.self, from: appliedJson)
    }

    func mediaStageControls(
        for kind: MediaItemKind,
        isFullscreen: Bool,
        canRate: Bool
    ) -> MediaStageControlsSpec {
        let kindJson = "\"\(kind.rawValue)\""
        if let json = try? coordinatorDriver.presentationMediaStageControlsJson(
            mediaKindJson: kindJson,
            isFullscreen: isFullscreen,
            canRate: canRate
        ), let spec = try? UiJson.decode(MediaStageControlsSpec.self, from: json) {
            return spec
        }
        let timed = kind.supportsAudio
        return MediaStageControlsSpec(
            mediaKind: kind,
            isFullscreen: isFullscreen,
            showPlaybackTransport: timed,
            showTimelineScrubber: timed,
            showAudioControls: timed,
            showStillZoomControls: kind == .image || kind == .comic,
            showComicPageControls: kind == .comic,
            showTopRatingStars: canRate,
            hudAutoHideMs: (timed || kind == .image || isFullscreen) ? 1_800 : nil
        )
    }

    func buildCommandPalette(
        context: CommandPaletteContext,
        query: String
    ) -> [CommandPaletteEntry] {
        guard let ctxJson = try? UiJson.encode(context),
              let resJson = try? coordinatorDriver.presentationBuildCommandPaletteJson(
                  contextJson: ctxJson,
                  query: query
              ),
              let entries = try? UiJson.decode([CommandPaletteEntry].self, from: resJson)
        else {
            return []
        }
        return entries
    }

    func freezeRatingTarget(_ request: RatingTargetFreezeRequest) -> Result<FrozenRatingTarget, Error> {
        do {
            let reqJson = try UiJson.encode(request)
            let frozenJson = try coordinatorDriver.presentationFreezeRatingTargetJson(requestJson: reqJson)
            let frozen = try UiJson.decode(FrozenRatingTarget.self, from: frozenJson)
            return .success(frozen)
        } catch {
            return .failure(error)
        }
    }

    /// Resolves a base `ViewSpec` for applying temporary quick filters or Save-As from a live view pane.
    func resolveBaseViewSpec(
        viewId: String,
        sourceKind: ViewSourceKind,
        title: String,
        layout: ViewLayout
    ) -> ViewSpec {
        if let persisted = viewsCatalog.persisted.first(where: { $0.itemId == viewId }) {
            return persisted.spec
        }
        if let builtin = viewsCatalog.builtin.first(where: { $0.id == viewId }) {
            return builtin.spec
        }
        let source: ViewSource
        switch sourceKind {
        case .works: source = .works
        case .similar: source = .similar
        case .directory: source = .directory(viewId: nil, subroot: [])
        case .items: source = .items(types: [])
        case .search: source = .search
        case .subscriptions: source = .subscriptions
        case .jobs: source = .jobs
        case .jobTargets: source = .jobTargets
        }
        return ViewSpec(
            name: title.isEmpty ? "View" : title,
            source: source,
            query: AppViewQuery(),
            presentation: ViewPresentation(layout: layout, fields: [], inspector: []),
            actions: [],
            mount: nil
        )
    }

    // MARK: - Rust Coordinator Entrypoints & Pane Reconciliation (Sinks 1–5)

    /// Reconciles Rust coordinator child pane groups against the active workspace topology
    /// and synchronizes per-pane atomic observation streams (Sink 1).
    @discardableResult
    func reconcileCoordinatorPanes() async -> PaneReconcileSummary? {
        await reconcileAndSyncPanes()
    }

    @discardableResult
    func reconcileAndSyncPanes() async -> PaneReconcileSummary? {
        // Background reconciliation has no opening pane to receive the disconnect banner.
        try? await reconcilePaneTopology()
    }

    var localLibraryAccessDenied: Bool {
        guard launchConfiguration?.supportsLocalServiceReconnect == true,
              let state = library?.snapshot(), state.closing || state.closed,
              case .PermissionDenied? = state.error else { return false }
        return true
    }

    var canChangeTargetSettings: Bool {
        closeTask == nil && !isClosed && !isAuthorizationRevoked && connectionSnapshot?.phase != .unauthorized
            && !localLibraryAccessDenied
    }

    private var canReportLocalFailure: Bool {
        onReconnectLocalService != nil && permissionsInitialized && !isClosed && closeTask == nil
            && !isAuthorizationRevoked && connectionSnapshot?.closed == false
            && connectionSnapshot?.phase != .unauthorized && workspaceSnapshot?.closed == false
    }

    var canReconnectLocalService: Bool { canReportLocalFailure && !localLibraryAccessDenied }

    private func revokeLocalLibraryAccess() async {
        guard !isAuthorizationRevoked, !isClosed, closeTask == nil else { return }
        let reason = "Library access was revoked."
        await handleAuthorizationRevoked(reason: reason)
        guard closeTask == nil, !isClosed, connectionSnapshot?.phase != .unauthorized else { return }
        // Rust ConnectionIntent::RevokeAuthorization is outside the generated Swift subset.
        struct RevokeAuthorization: Encodable {
            let kind = "revoke_authorization"
            let reason: String
        }
        _ = await sendConnectionIntent(RevokeAuthorization(reason: reason))
    }

    private func reportClosedLocalLibrary() async {
        if localLibraryAccessDenied {
            await revokeLocalLibraryAccess()
            return
        }
        guard connectionSnapshot?.phase == .connected else { return }
        _ = await dispatchConnection(.disconnect(reason: UiHostError.localLibraryDisconnected.localizedDescription))
    }

    private func hasUnresolvedViewReference() -> Bool {
        guard let workspaceSnapshot else { return false }
        for tab in workspaceSnapshot.tabs.values {
            for pane in tab.root.collectPanes() {
                guard let view = pane.viewState, !view.context.viewId.hasPrefix("batch:"),
                      observedViewPanes[pane.paneId] == nil else { continue }
                do { _ = try coordinatorDriver.viewPaneInstanceId(paneId: pane.paneId) }
                catch UiFfiError.NotFound { return true }
                catch { continue }
            }
        }
        return false
    }

    @discardableResult
    private func reconcilePaneTopology() async throws -> PaneReconcileSummary? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        return try await paneReconcileLock.withLock {
            guard !isClosed, !isAuthorizationRevoked else { return nil }
            let route = connectionSnapshot?.routeGeneration
            let sessions = viewSessionIdByPaneId
            let summary: PaneReconcileSummary
            do {
                let json = try await coordinatorDriver.reconcilePanesJson()
                summary = try UiJson.decode(PaneReconcileSummary.self, from: json)
            } catch UiFfiError.Closed {
                // Resolution precedes pane creation. A retired row stream or a closed
                // ViewSession is not evidence that the library itself was lost.
                guard !Task.isCancelled, !isClosed, closeTask == nil, !isAuthorizationRevoked,
                      workspaceSnapshot?.closed == false, connectionSnapshot?.closed == false,
                      connectionSnapshot?.phase != .unauthorized, connectionSnapshot?.routeGeneration == route,
                      sessions == viewSessionIdByPaneId else { return nil }
                guard canReportLocalFailure, hasUnresolvedViewReference() else {
                    recordError(UiFfiError.Closed)
                    return nil
                }
                await reportClosedLocalLibrary()
                guard !isAuthorizationRevoked else { return nil }
                throw UiHostError.localLibraryDisconnected
            } catch {
                if !isClosed { recordError(error) }
                return nil
            }
            for err in summary.retirementErrors {
                recordError(UiError(code: .internal, message: err))
            }

            let topo: (views: [String: String], inspectors: Set<String>, media: Set<String>)
            if let ws = workspaceSnapshot {
                topo = desiredPaneTopology(from: ws)
            } else {
                topo = ([:], [], [])
            }

            // 1. Detach retired panes AFTER `reconcilePanesJson()` drained them in Rust.
            for paneId in Set(observedViewPanes.keys).subtracting(topo.views.keys) {
                detachViewPane(paneId: paneId)
            }
            for paneId in Set(observedInspectorPanes.keys).subtracting(topo.inspectors) {
                detachInspectorPane(paneId: paneId)
            }
            // Another tab may have closed while Rust drained this batch. Its player
            // still needs both streams to acknowledge the remaining close work.
            for paneId in summary.retiredMediaPanes {
                detachMediaPane(paneId: paneId)
            }

            // 2. Attach or re-attach live panes (handling instance_id rotation cleanly).
            for (paneId, sessionId) in topo.views {
                guard let liveInstance = try? coordinatorDriver.viewPaneInstanceId(paneId: paneId) else { continue }
                if observedViewPanes[paneId]?.instanceId != liveInstance {
                    detachViewPane(paneId: paneId)
                    attachViewPaneStreams(paneId: paneId, sessionId: sessionId, observedRows: nil, observedPane: nil)
                }
            }
            for paneId in topo.inspectors {
                guard let liveInstance = try? coordinatorDriver.inspectorPaneInstanceId(paneId: paneId) else { continue }
                if observedInspectorPanes[paneId]?.instanceId != liveInstance {
                    detachInspectorPane(paneId: paneId)
                    attachInspectorPaneStream(paneId: paneId, observed: nil)
                }
            }
            for paneId in topo.media {
                guard let liveInstance = try? coordinatorDriver.mediaStageInstanceId(paneId: paneId) else { continue }
                // UIKit can register the stage before Rust publishes its first stream.
                // Detaching on first observation would discard its native drain participant.
                if let existing = observedMediaPanes[paneId] {
                    guard existing.instanceId != liveInstance else { continue }
                    detachMediaPane(paneId: paneId)
                }
                attachMediaPaneStream(paneId: paneId, observed: nil)
            }

            return summary
        }
    }

    private func detachViewPane(paneId: String) {
        if let existing = observedViewPanes.removeValue(forKey: paneId) {
            existing.tasks.forEach { $0.cancel() }
            if let sid = existing.sessionId {
                pendingSearchExits.remove(sid)
                appliedColumnPrefsSessions.remove(sid)
                viewSnapshots.removeValue(forKey: sid)
                viewWatermarks.removeValue(forKey: sid)
            }
        }
        revisionBarrier.finish(streamKey: "view:\(paneId)")
    }

    private func detachInspectorPane(paneId: String) {
        if let existing = observedInspectorPanes.removeValue(forKey: paneId) {
            existing.tasks.forEach { $0.cancel() }
        }
        inspectorSnapshots.removeValue(forKey: paneId)
        inspectorWatermarks.removeValue(forKey: paneId)
        revisionBarrier.finish(streamKey: "inspector:\(paneId)")
    }

    private func detachMediaPane(paneId: String) {
        if let existing = observedMediaPanes.removeValue(forKey: paneId) {
            existing.tasks.forEach { $0.cancel() }
        }
        if let retiring = retiringMediaParticipants.removeValue(forKey: paneId) {
            let drainErrors = retiring.finishMediaClose()
            for err in drainErrors {
                recordError(UiError(code: .internal, message: "media[\(paneId)]: \(err)"))
            }
        }
        mediaParticipants.removeValue(forKey: paneId)
        mediaStageSnapshots.removeValue(forKey: paneId)
        mediaDrainStates.removeValue(forKey: paneId)
        mediaStageWatermarks.removeValue(forKey: paneId)
        revisionBarrier.finish(streamKey: "media:\(paneId)")
    }

    private func attachViewPaneStreams(
        paneId: String,
        sessionId: String,
        observedRows existingRows: (any UiObservedRowStreamDriver)?,
        observedPane existingPane: (any UiObservedStreamDriver)?
    ) {
        let rowsObs: any UiObservedRowStreamDriver
        if let existingRows {
            rowsObs = existingRows
        } else {
            guard let fresh = try? coordinatorDriver.observeViewRowsStream(paneId: paneId) else { return }
            rowsObs = fresh
        }
        let instanceId = rowsObs.instanceId()
        var initialCursor = UiRowCursor<ViewSnapshot>()
        if let initial = try? initialCursor.receive(rowsObs.initialFrame(), reload: { [coordinatorDriver] in
            try coordinatorDriver.viewSnapshotEnvelope(paneId: paneId)
        }) {
            let resolvedSessionId = viewSessionIdByPaneId[paneId]
                ?? (initial.model.sessionId.isEmpty ? sessionId : initial.model.sessionId)
            paneIdByViewSessionId[resolvedSessionId] = paneId
            viewSessionIdByPaneId[paneId] = resolvedSessionId
            applyViewEnvelope(paneId: paneId, sessionId: resolvedSessionId, envelope: initial.envelope, decoded: initial.model)
        }

        var tasks: [Task<Void, Never>] = []
        if let updates = try? rowsObs.updates() {
            let startCursor = initialCursor
            tasks.append(Task { @MainActor [weak self] in
                defer { self?.revisionBarrier.finish(streamKey: "view:\(paneId)") }
                var cursor = startCursor
                do {
                    for try await frame in updates {
                        guard let self, !Task.isCancelled, !self.isClosed, !self.isAuthorizationRevoked,
                              self.observedViewPanes[paneId]?.instanceId == instanceId else { break }
                        do {
                            if let update = try cursor.receive(frame, reload: { [coordinatorDriver = self.coordinatorDriver] in
                                try coordinatorDriver.viewSnapshotEnvelope(paneId: paneId)
                            }) {
                                let sid = self.viewSessionIdByPaneId[paneId]
                                    ?? (update.model.sessionId.isEmpty ? sessionId : update.model.sessionId)
                                self.applyViewEnvelope(paneId: paneId, sessionId: sid, envelope: update.envelope, decoded: update.model)
                            }
                        } catch {
                            self.recordError(error)
                        }
                    }
                } catch {
                    if !Task.isCancelled { self?.recordError(error) }
                }
            })
        }

        let paneObs = existingPane ?? (try? coordinatorDriver.observeViewPaneStream(paneId: paneId))
        if let facts = try? paneObs?.facts() {
            tasks.append(Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled,
                              self.observedViewPanes[paneId]?.instanceId == instanceId else { break }
                        let sid = self.viewSessionIdByPaneId[paneId] ?? sessionId
                        await self.handleViewFact(paneId: paneId, sessionId: sid, expectedInstanceId: instanceId, fact: fact)
                    }
                } catch {}
            })
        }

        observedViewPanes[paneId] = ObservedPaneStream(
            instanceId: instanceId,
            sessionId: viewSessionIdByPaneId[paneId] ?? sessionId,
            tasks: tasks
        )
    }

    private func attachInspectorPaneStream(paneId: String, observed existing: (any UiObservedStreamDriver)?) {
        let obs: any UiObservedStreamDriver
        if let existing {
            obs = existing
        } else {
            guard let fresh = try? coordinatorDriver.observeInspectorStream(paneId: paneId) else { return }
            obs = fresh
        }
        let instanceId = obs.instanceId()
        applyInspectorEnvelope(paneId: paneId, envelope: obs.initialEnvelope())
        var tasks: [Task<Void, Never>] = []
        if let updates = try? obs.updates() {
            tasks.append(Task { @MainActor [weak self] in
                defer { self?.revisionBarrier.finish(streamKey: "inspector:\(paneId)") }
                do {
                    for try await envelope in updates {
                        guard let self, !Task.isCancelled,
                              self.observedInspectorPanes[paneId]?.instanceId == instanceId else { break }
                        self.applyInspectorEnvelope(paneId: paneId, envelope: envelope)
                    }
                } catch {}
            })
        }
        if let facts = try? obs.facts() {
            tasks.append(Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled,
                              self.observedInspectorPanes[paneId]?.instanceId == instanceId else { break }
                        await self.handleInspectorFact(paneId: paneId, expectedInstanceId: instanceId, fact: fact)
                    }
                } catch {}
            })
        }
        observedInspectorPanes[paneId] = ObservedPaneStream(instanceId: instanceId, sessionId: nil, tasks: tasks)
    }

    private func attachMediaPaneStream(paneId: String, observed existing: (any UiObservedStreamDriver)?) {
        let obs: any UiObservedStreamDriver
        if let existing {
            obs = existing
        } else {
            guard let fresh = try? coordinatorDriver.observeMediaStageStream(paneId: paneId) else { return }
            obs = fresh
        }
        let instanceId = obs.instanceId()
        let initial = obs.initialEnvelope()
        var tasks: [Task<Void, Never>] = []
        if let updates = try? obs.updates() {
            tasks.append(Task { @MainActor [weak self] in
                defer { self?.revisionBarrier.finish(streamKey: "media:\(paneId)") }
                var streamError: Error?
                do {
                    for try await envelope in updates {
                        guard let self, !Task.isCancelled,
                              self.observedMediaPanes[paneId]?.instanceId == instanceId else { break }
                        self.applyMediaStageEnvelope(paneId: paneId, envelope: envelope)
                    }
                } catch {
                    streamError = error
                    if let self, !Task.isCancelled, !self.isClosed, self.observedMediaPanes[paneId]?.instanceId == instanceId {
                        self.recordError(error)
                    }
                }
                if let self, !Task.isCancelled, !self.isClosed,
                   self.observedMediaPanes[paneId]?.instanceId == instanceId
                {
                    self.handleMediaStreamEnded(paneId: paneId, error: streamError)
                }
            })
        }
        if let facts = try? obs.facts() {
            tasks.append(Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled,
                              self.observedMediaPanes[paneId]?.instanceId == instanceId else { break }
                        self.handleMediaStageFact(paneId: paneId, expectedInstanceId: instanceId, fact: fact)
                    }
                } catch {
                    if let self, !Task.isCancelled, !self.isClosed, self.observedMediaPanes[paneId]?.instanceId == instanceId {
                        self.recordError(error)
                    }
                }
            })
        }
        observedMediaPanes[paneId] = ObservedPaneStream(instanceId: instanceId, sessionId: nil, tasks: tasks)
        // A mounted stage can synchronously request its instance-bound reader.
        applyMediaStageEnvelope(paneId: paneId, envelope: initial)
    }

    /// Routes `View -> Workspace -> MediaStage` opening exclusively through Rust `TroveUiCoordinator` (Sink 2).
    @discardableResult
    func openMediaFromView(
        tabId: String,
        viewPaneId: String,
        target: MediaOpenTarget
    ) async -> String? {
        guard !isClosed, !isAuthorizationRevoked,
              let targetJson = try? UiJson.encode(target)
        else { return nil }
        do {
            let mediaPaneId = try await coordinatorDriver.openMediaFromViewJson(
                tabId: tabId,
                viewPaneId: viewPaneId,
                targetJson: targetJson
            )
            await reconcileAndSyncPanes()
            return mediaPaneId
        } catch {
            recordError(error)
            return nil
        }
    }

    @discardableResult
    func openMediaFromViewViaCoordinator(
        tabId: String,
        viewPaneId: String,
        target: MediaOpenTarget
    ) async -> String? {
        await openMediaFromView(tabId: tabId, viewPaneId: viewPaneId, target: target)
    }

    /// Resolves authoritative Work rating OCC context from Rust `TroveUiCoordinator` across hydrated panes (Sink 3).
    func resolveWorkRatingContext(workId: String) -> WorkRatingContext? {
        guard let json = try? coordinatorDriver.resolveWorkRatingContextJson(workId: workId) else {
            return nil
        }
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
        guard !isClosed, !isAuthorizationRevoked,
              let kindJson = try? UiJson.encode(derivationKind),
              let tierJson = try? UiJson.encode(pixelTier)
        else { return }
        try? await coordinatorDriver.reportPaneThumbnailRange(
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

    // MARK: - Session Acquisition (Coordinator-Managed Per-Pane View / Inspector / MediaStage)

    @discardableResult
    func ensureViewSession(
        sessionId: String,
        viewId: String,
        specJson: String? = nil,
        contextJson: String? = nil
    ) async throws -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        if let existing = inFlightViewEnsureTasks[sessionId] {
            return try await existing.value
        }
        let task = Task<ViewSnapshot?, Error> { @MainActor [weak self] in
            guard let self else { return nil }
            return try await self.performEnsureViewSession(
                sessionId: sessionId,
                viewId: viewId,
                specJson: specJson,
                contextJson: contextJson
            )
        }
        inFlightViewEnsureTasks[sessionId] = task
        defer { inFlightViewEnsureTasks.removeValue(forKey: sessionId) }
        return try await task.value
    }

    private func performEnsureViewSession(
        sessionId: String,
        viewId: String,
        specJson: String?,
        contextJson: String?
    ) async throws -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let paneId = try await activeViewPaneId(for: sessionId) else {
            return viewSnapshots[sessionId]
        }
        if observedViewPanes[paneId] == nil {
            let rows = try coordinatorDriver.observeViewRowsStream(paneId: paneId)
            let pane = try? coordinatorDriver.observeViewPaneStream(paneId: paneId)
            attachViewPaneStreams(paneId: paneId, sessionId: sessionId, observedRows: rows, observedPane: pane)
        }

        if viewId.hasPrefix("batch:") {
            let runId = String(viewId.dropFirst("batch:".count)).trimmingCharacters(in: .whitespacesAndNewlines)
            if let batchCtx = pendingBatchContextsByRunId[runId], !batchCtx.workIds.isEmpty,
               viewSnapshots[sessionId]?.batchContext == nil
            {
                return try await openBatchViewSession(sessionId: sessionId, context: batchCtx)
            }
        }

        var restoredContext = false
        let currentPhase = viewSnapshots[sessionId]?.phase
        let isFailedFirstPage: Bool
        switch currentPhase {
        case .error, .disconnected: isFailedFirstPage = true
        default: isFailedFirstPage = false
        }
        if !isFailedFirstPage,
           let contextJson, !contextJson.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
           let ctx = try? UiJson.decode(ViewOpenContextPayload.self, from: contextJson),
           !appliedColumnPrefsSessions.contains(sessionId)
        {
            appliedColumnPrefsSessions.insert(sessionId)
            let queryOverride: AppViewQuery? = ctx.queryOverride
                ?? ctx.queryOverrideJson.flatMap { try? UiJson.decode(AppViewQuery.self, from: $0) }
            let restore = ViewIntent.restoreContext(
                layout: ctx.layout ?? viewSnapshots[sessionId]?.layout ?? .list,
                path: ctx.path ?? ctx.columnPath ?? [],
                queryOverride: queryOverride,
                selection: ctx.selection,
                anchor: ctx.anchorRowId ?? ctx.anchor?.rowId,
                listColumnPrefs: ctx.listColumnPrefs
            )
            _ = await dispatchView(sessionId: sessionId, restore)
            restoredContext = true
            if let searchQuery = ctx.searchQuery, !searchQuery.isEmpty {
                await restoreSearchContextIfNeeded(
                    sessionId: sessionId,
                    searchQuery: searchQuery,
                    selection: ctx.selection,
                    anchor: ctx.anchor
                )
            }
        } else if !isFailedFirstPage,
                  !appliedColumnPrefsSessions.contains(sessionId),
                  let savedPrefs = await loadListColumnPreferences(forViewId: viewId)
        {
            appliedColumnPrefsSessions.insert(sessionId)
            let current = viewSnapshots[sessionId]
            let restore = ViewIntent.restoreContext(
                layout: current?.layout ?? .list,
                path: [],
                queryOverride: nil,
                selection: current?.selection,
                anchor: nil,
                listColumnPrefs: savedPrefs
            )
            _ = await dispatchView(sessionId: sessionId, restore)
            restoredContext = true
        }

        if !restoredContext, viewSnapshots[sessionId]?.phase == .idle {
            _ = await dispatchView(sessionId: sessionId, .requestPage(direction: .initial))
        }
        return viewSnapshots[sessionId]
    }

    /// Restores active search query, results, selection, and collapsed-to-pill input state on a cloned or
    /// restored coordinator View pane so split-pane search never resets to default unfiltered rows (B01/B08).
    func restoreSearchContextIfNeeded(
        sessionId: String,
        searchQuery: String,
        selection: String? = nil,
        anchor: ViewAnchor? = nil
    ) async {
        let trimmed = searchQuery.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty, !isClosed, !isAuthorizationRevoked else { return }
        guard paneId(forViewSessionId: sessionId) != nil else { return }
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

    /// Opens a real Rust-backed Works View strictly scoped to authorized imported batch work IDs (D06).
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

    /// Binds a live D06 batch result view directly inside its reconciled coordinator view pane.
    @discardableResult
    func openBatchViewSession(
        sessionId: String,
        context: BatchViewOpenContext
    ) async throws -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let paneId = try await activeViewPaneId(for: sessionId) else {
            return viewSnapshots[sessionId]
        }
        if observedViewPanes[paneId] == nil {
            attachViewPaneStreams(paneId: paneId, sessionId: sessionId, observedRows: nil, observedPane: nil)
        }
        let batchJson = try UiJson.encode(context)
        let decisionJson = try await coordinatorDriver.openBatchViewJsonInPane(
            paneId: paneId,
            batchContextJson: batchJson
        )
        await revisionBarrier.awaitDecision(
            streamKey: "view:\(paneId)",
            decisionJson: decisionJson,
            currentWatermark: { self.viewWatermarks[sessionId] ?? EnvelopeWatermark() }
        )
        if viewSnapshots[sessionId]?.phase == .idle {
            _ = await dispatchView(sessionId: sessionId, .requestPage(direction: .initial))
        }
        return viewSnapshots[sessionId]
    }

    /// Propagates a newly saved `ViewSpec` to every open coordinator View pane showing `viewId` (3B-P1-11).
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
        if observedInspectorPanes[paneId] == nil {
            if (try? coordinatorDriver.inspectorPaneInstanceId(paneId: paneId)) != nil {
                attachInspectorPaneStream(paneId: paneId, observed: nil)
            } else {
                scheduleReconcilePanes()
            }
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

    /// Single Rust-owned rating write path for BOTH View Inspector panes (via `InspectorIntent.prepareWriteAction`
    /// bridged automatically in Rust `inspector.write_prepared -> action_center`) AND MediaStage player-focused
    /// `1`-`5`/`0` keys (via Rust `resolveWorkRatingContextJson` + `presentationFreezeRatingTargetJson`).
    func requestInspectorRating(
        paneId: String,
        stars: UInt8?,
        activeFilterMayExclude: Bool = false,
        keyboardTarget: InspectorSnapshot? = nil
    ) async {
        guard !isClosed, !isAuthorizationRevoked else { return }

        // 1. View pane with live Rust Inspector: dispatch `PrepareWriteAction`; Rust coordinator's
        //    declarative R2 bridge (`inspector.write_prepared -> action_center`) owns the commit & broadcast.
        if let snap = inspectorSnapshots[paneId] {
            guard snap.canRate else { return }
            let actionKey = stars == nil ? "work.clearRating" : "work.rate"
            var paramsObj: [String: JSONValue] = [
                "active_filter_may_exclude": .bool(activeFilterMayExclude),
            ]
            if let keyboardTarget {
                guard keyboardTarget == keyboardRatingInspector(paneId: paneId),
                      let workId = keyboardTarget.resolvedWorkId, let rowId = keyboardTarget.target?.rowId else { return }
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
            return
        }

        // 2. Media stage pane focused (`1`-`5`/`0` keys): freeze authoritative OCC target inside Rust
        //    via `resolveWorkRatingContextJson` + `presentationFreezeRatingTargetJson`.
        guard let mediaSnap = mediaStageSnapshots[paneId],
              let target = mediaSnap.currentTarget,
              let workId = target.workId, !workId.isEmpty
        else { return }

        let context = resolveWorkRatingContext(workId: workId)
        let input: WorkRatingInput = stars.map { .stars(stars: $0) } ?? .clear
        let request = RatingTargetFreezeRequest(
            workId: workId,
            bindingId: context?.bindingId ?? target.bindingId,
            expectedVersion: context?.expectedVersion,
            previousRating100: context?.previousRating100,
            workTitle: target.title,
            input: input,
            toggleClearOnSameStar: false,
            activeFilterMayExclude: activeFilterMayExclude,
            canWriteRating: !isReadOnlyEnforced,
            readOnlyCeiling: isReadOnlyEnforced,
            ratingLocked: false
        )
        do {
            let reqJson = try UiJson.encode(request)
            let frozenJson = try coordinatorDriver.presentationFreezeRatingTargetJson(requestJson: reqJson)
            let frozen = try UiJson.decode(FrozenRatingTarget.self, from: frozenJson)
            guard !frozen.isNoop else { return }
            _ = await dispatchAction(.rateWork(
                commandId: UUIDv7.generate(),
                workId: frozen.workId,
                bindingId: frozen.bindingId,
                expectedVersion: frozen.expectedVersion,
                previousRating100: frozen.previousRating100,
                input: frozen.effectiveInput,
                activeFilterMayExclude: frozen.activeFilterMayExclude
            ))
        } catch {
            recordError(error)
        }
    }

    /// Freezes a specific `ViewRow`'s rating target synchronously via Rust `presentationFreezeRatingTargetJson`
    /// and dispatches the mutation to `ActionCenter` so mid-flight selection changes can NEVER misroute the write.
    @discardableResult
    func rateFrozenViewRow(
        sessionId: String,
        row: ViewRow,
        stars: UInt8?,
        toggleClearOnSameStar: Bool = true,
        activeFilterMayExclude: Bool = false
    ) async -> Bool {
        guard !isClosed, !isAuthorizationRevoked else { return false }
        let viewSnap = viewSnapshots[sessionId]
        let readOnly = isReadOnlyEnforced || (viewSnap?.readOnlyCeiling == true)
        guard !readOnly, viewSnap?.capabilities.canRate != false else { return false }
        guard let workId = row.workId, !workId.isEmpty else { return false }
        let explicitlyDisabled = row.availableActions.contains {
            $0.scope == .row && ($0.key == "work.rate" || $0.key == "rate_work") && !$0.enabled
        }
        guard !explicitlyDisabled else { return false }

        let context = resolveWorkRatingContext(workId: workId)
        let resolvedVersion = row.workVersion ?? context?.expectedVersion
        let previousRating = row.effectiveRating100 ?? context?.previousRating100
        let input: WorkRatingInput = stars.map { $0 == 0 ? .clear : .stars(stars: $0) } ?? .clear

        if let expectedVersion = resolvedVersion, !expectedVersion.isEmpty {
            let request = RatingTargetFreezeRequest(
                workId: workId,
                bindingId: row.binding?.bindingId ?? context?.bindingId,
                expectedVersion: expectedVersion,
                previousRating100: previousRating,
                workTitle: row.title,
                input: input,
                toggleClearOnSameStar: toggleClearOnSameStar,
                activeFilterMayExclude: activeFilterMayExclude,
                canWriteRating: !readOnly,
                readOnlyCeiling: readOnly,
                ratingLocked: false
            )
            switch freezeRatingTarget(request) {
            case let .success(frozen):
                guard !frozen.isNoop else { return true }
                _ = await dispatchAction(.rateWork(
                    commandId: UUIDv7.generate(),
                    workId: frozen.workId,
                    bindingId: frozen.bindingId,
                    expectedVersion: frozen.expectedVersion,
                    previousRating100: frozen.previousRating100,
                    input: frozen.effectiveInput,
                    activeFilterMayExclude: frozen.activeFilterMayExclude
                ))
                return true
            case let .failure(error):
                recordError(error)
                return false
            }
        }

        // Fallback when a synthetic row has no `workVersion` yet: route through the frozen `RowActionTarget`.
        let effectiveClear: Bool = {
            if stars == nil || stars == 0 { return true }
            if toggleClearOnSameStar, let s = stars, previousRating == Int64(s) * 20 { return true }
            return false
        }()
        let actionKey = effectiveClear ? "work.clearRating" : "work.rate"
        let payloadJson = effectiveClear ? #"{"clear":true}"# : #"{"stars":\#(stars ?? 0)}"#
        _ = await dispatchViewRowAction(
            sessionId: sessionId,
            target: RowActionTarget(row),
            actionKey: actionKey,
            payloadJson: payloadJson
        )
        return true
    }

    /// Freezes the currently displayed Media Stage target synchronously via Rust
    /// `presentationFreezeRatingTargetJson` before dispatching so rapid item switches cannot misroute ratings.
    @discardableResult
    func rateFrozenMediaStageTarget(
        paneId: String,
        target: MediaOpenTarget,
        stars: UInt8?,
        previousRating100: Int64? = nil,
        toggleClearOnSameStar: Bool = true
    ) async -> Bool {
        guard !isClosed, !isAuthorizationRevoked, !isReadOnlyEnforced else { return false }
        guard let workId = target.workId, !workId.isEmpty else { return false }

        let context = resolveWorkRatingContext(workId: workId)
        let resolvedPrevious = previousRating100 ?? context?.previousRating100
        let input: WorkRatingInput = stars.map { $0 == 0 ? .clear : .stars(stars: $0) } ?? .clear
        let request = RatingTargetFreezeRequest(
            workId: workId,
            bindingId: context?.bindingId ?? target.bindingId,
            expectedVersion: context?.expectedVersion,
            previousRating100: resolvedPrevious,
            workTitle: target.title,
            input: input,
            toggleClearOnSameStar: toggleClearOnSameStar,
            activeFilterMayExclude: false,
            canWriteRating: !isReadOnlyEnforced,
            readOnlyCeiling: isReadOnlyEnforced,
            ratingLocked: false
        )
        switch freezeRatingTarget(request) {
        case let .success(frozen):
            guard !frozen.isNoop else { return true }
            _ = await dispatchAction(.rateWork(
                commandId: UUIDv7.generate(),
                workId: frozen.workId,
                bindingId: frozen.bindingId,
                expectedVersion: frozen.expectedVersion,
                previousRating100: frozen.previousRating100,
                input: frozen.effectiveInput,
                activeFilterMayExclude: frozen.activeFilterMayExclude
            ))
            return true
        case let .failure(error):
            // If an inspector session exists for this pane, fall back to Rust Inspector write preparation.
            if let snap = inspectorSnapshots[paneId], snap.canRate, snap.resolvedWorkId == workId {
                let isSame = toggleClearOnSameStar && stars != nil && resolvedPrevious == Int64(stars!) * 20
                let effectiveStars: UInt8? = (stars == nil || stars == 0 || isSame) ? nil : stars
                await requestInspectorRating(paneId: paneId, stars: effectiveStars)
                return true
            }
            recordError(error)
            return false
        }
    }

    @discardableResult
    func ensureMediaStageSession(paneId: String) throws -> MediaStageSnapshot? {
        if let existing = mediaStageSnapshots[paneId] {
            return existing
        }
        if observedMediaPanes[paneId] == nil {
            if (try? coordinatorDriver.mediaStageInstanceId(paneId: paneId)) != nil {
                attachMediaPaneStream(paneId: paneId, observed: nil)
            } else {
                scheduleReconcilePanes()
            }
        }
        return mediaStageSnapshots[paneId]
    }

    func adjacentImageSource(
        for paneId: String,
        expectedMediaGeneration: UInt64? = nil
    ) -> (any AdjacentImageSource)? {
        guard !disableImagePrefetchForTesting, !isAuthorizationRevoked else { return nil }
        let expectedInstanceId = observedMediaPanes[paneId]?.instanceId
        let generation = expectedMediaGeneration ?? mediaStageSnapshots[paneId]?.activeMediaGeneration
        return coordinatorDriver.adjacentImageSource(
            paneId: paneId,
            expectedInstanceId: expectedInstanceId,
            expectedMediaGeneration: generation
        )
    }

    private func discardAdjacentImages() {
        coordinatorDriver.mediaStageDiscardAllAdjacentImages()
    }

    func activeMediaHandle(
        for paneId: String,
        expectedMediaGeneration: UInt64? = nil
    ) -> TroveLibraryMedia? {
        guard let instanceId = observedMediaPanes[paneId]?.instanceId,
              let generation = expectedMediaGeneration ?? mediaStageSnapshots[paneId]?.activeMediaGeneration
        else {
            return nil
        }
        return try? coordinatorDriver.activeMediaForInstance(
            paneId: paneId,
            expectedInstanceId: instanceId,
            expectedMediaGeneration: generation
        )
    }

    func unsettledManagementTasks() throws -> [PendingWorkTaskRef] {
        try UiJson.decode([PendingWorkTaskRef].self, from: try appDriver.unsettledManagementTasksJson())
    }

    func acknowledgeRetainedManagementCancellation(task: UiTaskRef) throws -> Bool {
        try appDriver.acknowledgeRetainedManagementCancellation(task: task)
    }

    func hasMediaStageDriver(paneId: String) -> Bool {
        observedMediaPanes[paneId] != nil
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
        paneId: String,
        sessionId: String,
        envelope: UiSnapshotEnvelope,
        decoded supplied: ViewSnapshot? = nil
    ) {
        defer { revisionBarrier.notify(streamKey: "view:\(paneId)", envelope: envelope) }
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
        if case let .error(error) = decoded.phase, error.code == .closed, canReportLocalFailure {
            let route = connectionSnapshot?.routeGeneration
            Task { @MainActor [weak self] in
                guard let self, self.canReportLocalFailure, self.connectionSnapshot?.routeGeneration == route,
                      self.viewSessionIdByPaneId[paneId] == sessionId,
                      self.observedViewPanes[paneId]?.instanceId == envelope.instanceId,
                      self.viewSnapshots[sessionId]?.phase == decoded.phase else { return }
                await self.reportClosedLocalLibrary()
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
        defer { revisionBarrier.notify(streamKey: "inspector:\(paneId)", envelope: envelope) }
        guard !isAuthorizationRevoked else { return }
        var watermark = inspectorWatermarks[paneId] ?? EnvelopeWatermark()
        guard watermark.shouldAccept(envelope) else {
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
        defer { revisionBarrier.notify(streamKey: "media:\(paneId)", envelope: envelope) }
        var watermark = mediaStageWatermarks[paneId] ?? EnvelopeWatermark()
        guard watermark.shouldAccept(envelope) else {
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
            if let participant = retiringMediaParticipants[paneId] ?? mediaParticipants[paneId]?.value {
                participant.receiveMediaDrainProgress(pendingWork: decoded.pendingWork.filter(\.isNativeDrainWork))
            } else {
                autoSettleUnmountedMediaDrainWork(paneId: paneId, pendingWork: decoded.pendingWork)
            }
            return
        }
        mediaStageSnapshots[paneId] = decoded
        if retiringMediaParticipants[paneId] == nil && mediaParticipants[paneId]?.value == nil {
            autoSettleUnmountedMediaDrainWork(paneId: paneId, pendingWork: decoded.pendingWork)
        }
        for observer in mediaStageObservers[paneId, default: [:]].values {
            observer(decoded)
        }
    }

    /// Auto-acknowledges native drain directives for media panes that have NO mounted
    /// `MediaStageViewController` participant (and therefore zero native players or display surfaces).
    private func autoSettleUnmountedMediaDrainWork(paneId: String, pendingWork: [PendingMediaStageWork]) {
        guard !isClosed,
              retiringMediaParticipants[paneId] == nil,
              mediaParticipants[paneId]?.value == nil
        else { return }
        for pending in pendingWork where pending.isNativeDrainWork && submittedMediaReplies[pending.identity] == nil {
            let reply: MediaStageReply
            switch pending.work {
            case .stopAudio:
                reply = .audioStopped()
            case .releaseSurfaces:
                reply = .surfacesReleased()
            case .awaitBackendClose:
                reply = .backendClosed(acknowledged: true)
            case let .retireNativeMedia(_, gen):
                reply = .nativeMediaRetired(generation: gen)
            default:
                continue
            }
            Task { @MainActor [weak self] in
                guard let self, !self.isClosed,
                      self.retiringMediaParticipants[paneId] == nil,
                      self.mediaParticipants[paneId]?.value == nil
                else { return }
                guard await self.shouldExecuteMediaWork(paneId: paneId, task: pending.identity) else { return }
                _ = await self.completeMediaStageWork(paneId: paneId, task: pending.identity, reply: reply)
            }
        }
    }

    // MARK: - Typed Intent Dispatchers (Pure `UiDispatchDecision` -> Observed Stream State)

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
            let decisionJson = try await coordinatorDriver.dispatchWorkspaceJson(intentJson: json)
            await revisionBarrier.awaitDecision(
                streamKey: "workspace",
                decisionJson: decisionJson,
                currentWatermark: { self.workspaceWatermark }
            )
            return workspaceSnapshot
        } catch {
            recordError(error)
            return workspaceSnapshot
        }
    }

    func computeWorkspaceLayout(width: Double, height: Double, chrome: LayoutChrome? = nil) -> ComputedLayout? {
        do {
            let chromeJson = try chrome.map { try UiJson.encode($0) }
            let json = try coordinatorDriver.computeLayoutJson(width: width, height: height, chromeJson: chromeJson)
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
        guard let paneId = try? await activeViewPaneId(for: sessionId) else { return viewSnapshots[sessionId] }
        do {
            let json = try UiJson.encode(intent)
            let decisionJson = try await coordinatorDriver.dispatchViewJson(paneId: paneId, intentJson: json)
            await revisionBarrier.awaitDecision(
                streamKey: "view:\(paneId)",
                decisionJson: decisionJson,
                currentWatermark: { self.viewWatermarks[sessionId] ?? EnvelopeWatermark() }
            )
            return viewSnapshots[sessionId]
        } catch {
            recordError(error)
            return viewSnapshots[sessionId]
        }
    }

    /// Reports List/Gallery visible rows AND pixel offset to Rust `viewSetViewportAnchor` (A03/A07).
    @discardableResult
    func setViewViewportAnchor(
        sessionId: String,
        firstVisibleRowId: String?,
        visibleRowIds: [String],
        pixelOffset: Double?
    ) async -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return viewSnapshots[sessionId] }
        guard let paneId = paneId(forViewSessionId: sessionId) else { return viewSnapshots[sessionId] }
        let safeOffset = pixelOffset.flatMap { $0.isFinite ? $0 : nil }
        do {
            let decisionJson = try await coordinatorDriver.viewSetViewportAnchor(
                paneId: paneId,
                firstVisibleRowId: firstVisibleRowId,
                visibleRowIds: visibleRowIds,
                pixelOffset: safeOffset
            )
            await revisionBarrier.awaitDecision(
                streamKey: "view:\(paneId)",
                decisionJson: decisionJson,
                currentWatermark: { self.viewWatermarks[sessionId] ?? EnvelopeWatermark() }
            )
            return viewSnapshots[sessionId]
        } catch {
            recordError(error)
            return viewSnapshots[sessionId]
        }
    }

    /// Reads the most recently persisted viewport anchor `(first_visible_row_id, pixel_offset)` from Rust (A03/A07).
    func viewViewportAnchor(sessionId: String) -> ViewportAnchorState? {
        guard let paneId = paneId(forViewSessionId: sessionId),
              let json = try? coordinatorDriver.viewViewportAnchorJson(paneId: paneId),
              let decoded = try? UiJson.decode(ViewportAnchorState.self, from: json)
        else { return nil }
        return decoded
    }

    /// Executes a row-level `availableActions` command directly through Rust `dispatchViewRowActionInPane`
    /// -> `ActionCenter`, binding OCC `expected_version` and `previous_rating100` from the view pane (A05).
    @discardableResult
    func dispatchViewRowAction(
        sessionId: String,
        target: RowActionTarget,
        actionKey: String,
        commandId: String = UUIDv7.generate(),
        payloadJson: String? = nil
    ) async -> ActionCenterSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return actionCenterSnapshot }
        guard let paneId = paneId(forViewSessionId: sessionId) else {
            recordError(UiError(code: .notFound, message: "View session \(sessionId) is not active."))
            return actionCenterSnapshot
        }
        do {
            let decisionJson = try await coordinatorDriver.dispatchViewRowActionInPane(
                paneId: paneId,
                target: UiRowActionTarget(
                    rowId: target.rowId, itemId: target.itemId, workId: target.workId,
                    bindingJson: try target.binding.map { try UiJson.encode($0) }
                ),
                actionKey: actionKey,
                commandId: commandId,
                payloadJson: payloadJson
            )
            await revisionBarrier.awaitDecision(
                streamKey: "actionCenter",
                decisionJson: decisionJson,
                currentWatermark: { self.actionCenterWatermark }
            )
            return actionCenterSnapshot
        } catch {
            recordError(error)
            return actionCenterSnapshot
        }
    }

    /// Executes a view toolbar/row action (e.g. `"view.rerandomize"`) via coordinator `ViewIntent.runAction`,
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
        guard let paneId = paneId(forViewSessionId: sessionId) else { return viewSnapshots[sessionId] }
        do {
            if let target {
                pendingRowActions[commandId] = (sessionId, target, payloadJson)
            }
            let payload: JSONValue
            if let payloadJson, !payloadJson.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
               let decoded = try? UiJson.decode(JSONValue.self, from: payloadJson)
            {
                payload = decoded
            } else {
                payload = .null
            }
            let intent = ViewIntent.runAction(
                actionKey: actionKey,
                rowId: target?.rowId,
                commandId: commandId,
                payload: payload
            )
            let decisionJson = try await coordinatorDriver.dispatchViewJson(
                paneId: paneId,
                intentJson: try UiJson.encode(intent)
            )
            await revisionBarrier.awaitDecision(
                streamKey: "view:\(paneId)",
                decisionJson: decisionJson,
                currentWatermark: { self.viewWatermarks[sessionId] ?? EnvelopeWatermark() }
            )
            return viewSnapshots[sessionId]
        } catch {
            pendingRowActions.removeValue(forKey: commandId)
            recordError(error)
            return viewSnapshots[sessionId]
        }
    }

    /// Reloads the authoritative persisted view definition (`spec` + OCC `definition_version`) from Rust
    /// via `resolveViewReferenceJson`, refreshes the view catalog, pushes `DefinitionVersionedRefreshed`
    /// into the active view pane, and triggers `.applyRefresh` (G02/G03 / P1-8).
    @discardableResult
    func reloadViewDefinition(sessionId: String, viewId: String) async -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let paneId = paneId(forViewSessionId: sessionId) else {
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
            let dec1 = try await coordinatorDriver.dispatchViewJson(
                paneId: paneId,
                intentJson: try UiJson.encode(refreshDefIntent)
            )
            await revisionBarrier.awaitDecision(
                streamKey: "view:\(paneId)",
                decisionJson: dec1,
                currentWatermark: { self.viewWatermarks[sessionId] ?? EnvelopeWatermark() }
            )
            let dec2 = try await coordinatorDriver.dispatchViewJson(
                paneId: paneId,
                intentJson: try UiJson.encode(ViewIntent.applyRefresh)
            )
            await revisionBarrier.awaitDecision(
                streamKey: "view:\(paneId)",
                decisionJson: dec2,
                currentWatermark: { self.viewWatermarks[sessionId] ?? EnvelopeWatermark() }
            )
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
            let mode: SaveAsExecutionMode = hasPendingBeforeDispatch
                ? .retryPending
                : .createNew(newName: trimmedName)
            let result = await runSaveAsOrReconcile(
                driver: driver,
                sourceViewId: openableSourceId,
                mode: mode,
                preferredLayout: preferredLayout
            )
            return result
        } catch {
            recordError(error)
            return nil
        }
    }

    /// Saves a Rust-built quick-filtered `ViewSpec` as a new mount-stripped view via
    /// `TroveUiViewEditor` / `DualClassCommandJournal` Save-As CAS.
    @discardableResult
    func saveFilteredViewAs(
        sourceViewId: String,
        filteredSpec: ViewSpec,
        newName: String,
        preferredLayout: ViewLayout? = nil
    ) async -> ViewRecord? {
        let trimmedName = newName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard closeTask == nil, !trimmedName.isEmpty, !isClosed, !isAuthorizationRevoked else { return nil }
        pendingEditorOperations += 1
        defer { finishEditorOperation() }
        if isReadOnlyEnforced {
            recordError(UiError(code: .permissionDenied, message: "Cannot save a filtered view while read-only ceiling is active."))
            return nil
        }
        let openableSourceId = Self.openableViewReference(fromLedgerSourceKey: sourceViewId)
        do {
            let driver = try await openViewEditorDriver(existingViewId: openableSourceId, canPublishMounts: false)
            let hasPendingBeforeDispatch = Self.editorHasPendingSaveAs(driver)
            if !hasPendingBeforeDispatch {
                _ = try await driver.dispatchJson(
                    intentJson: UiJson.encode(ViewEditorIntent.setPredicate(predicate: filteredSpec.query.predicate))
                )
                _ = try await driver.dispatchJson(
                    intentJson: UiJson.encode(ViewEditorIntent.setMount(mount: nil))
                )
            }
            let mode: SaveAsExecutionMode = hasPendingBeforeDispatch
                ? .retryPending
                : .createNew(newName: trimmedName)
            return await runSaveAsOrReconcile(
                driver: driver,
                sourceViewId: openableSourceId,
                mode: mode,
                preferredLayout: preferredLayout ?? filteredSpec.presentation.layout
            )
        } catch {
            recordError(error)
            return nil
        }
    }

    /// Performs Rust's strictly read-only receipt check for an unresolved Save-As command for
    /// `sourceViewId` (or `nil` for a new-view editor) using its preserved `command_id` (P1-01).
    /// NEVER auto-creates a view; unapplied entries remain pending until explicit user retry.
    @discardableResult
    func reconcilePendingSaveAs(
        sourceViewId: String?,
        preferredLayout: ViewLayout? = nil
    ) async -> ViewRecord? {
        guard closeTask == nil, !isClosed, !isAuthorizationRevoked else { return nil }
        pendingEditorOperations += 1
        defer { finishEditorOperation() }
        // P0-1 / P1-01: Receipt reconciliation runs only after permissions initialize; under
        // read-only ceiling it never mutates or creates views.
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
                return nil
            }
            return await runSaveAsOrReconcile(
                driver: driver,
                sourceViewId: openableSourceId,
                mode: .reconcileReceiptOnly,
                preferredLayout: preferredLayout
            )
        } catch {
            recordError(error)
            return nil
        }
    }

    /// Explicitly retries an unresolved Save-As command reusing its preserved `command_id`
    /// under live write authorization (P1-01 — ONLY invoked on explicit user retry, NEVER on reopen!).
    @discardableResult
    func retryPendingSaveAs(
        sourceViewId: String?,
        preferredLayout: ViewLayout? = nil
    ) async -> ViewRecord? {
        guard closeTask == nil, !isClosed, !isAuthorizationRevoked else { return nil }
        pendingEditorOperations += 1
        defer { finishEditorOperation() }
        guard permissionsInitialized, !isReadOnlyEnforced else {
            recordError(UiError(code: .permissionDenied, message: "Cannot retry pending Save As while read-only ceiling is active."))
            return nil
        }
        let openableSourceId = sourceViewId.map { Self.openableViewReference(fromLedgerSourceKey: $0) }
        do {
            let driver = try await openViewEditorDriver(existingViewId: openableSourceId, canPublishMounts: false)
            guard Self.editorHasPendingSaveAs(driver) else {
                _ = try? await driver.close()
                clearPendingSaveAsSource(openableSourceId)
                return nil
            }
            return await runSaveAsOrReconcile(
                driver: driver,
                sourceViewId: openableSourceId,
                mode: .retryPending,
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

    private enum SaveAsExecutionMode: Sendable {
        case createNew(newName: String)
        case reconcileReceiptOnly
        case retryPending
    }

    private enum SaveAsWaitOutcome: Sendable {
        case saved(ViewRecord)
        case unresolvedPending(reason: String?)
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
        mode: SaveAsExecutionMode,
        preferredLayout: ViewLayout?
    ) async -> ViewRecord? {
        // Rust's `TroveUiViewEditor` commits the Save-As CAS checkpoint directly into SQLite
        // `DualClassCommandJournal` inside `dispatchJson(SaveAs)` / `retryPendingSaveAs()`;
        // `reconcilePendingSaveAs()` is strictly read-only receipt lookup (P1-01).
        let factsStream = driver.facts()
        let statesStream = driver.states()
        let commandId: String?
        let dispatchRevision: UInt64
        do {
            let env: UiSnapshotEnvelope
            switch mode {
            case .reconcileReceiptOnly:
                env = try await driver.reconcilePendingSaveAs()
            case .retryPending:
                env = try await driver.retryPendingSaveAs()
            case let .createNew(newName):
                let json = try UiJson.encode(ViewEditorIntent.saveAs(newName: newName))
                env = try await driver.dispatchJson(intentJson: json)
            }
            dispatchRevision = env.revision
            let snap = try? UiJson.decode(ViewEditorSnapshot.self, from: env.json)
            if case let .error(err) = snap?.phase {
                throw err
            }
            commandId = snap?.pendingSaveAs?.commandId ?? snap?.savedAsReceipt?.commandId
            if let receipt = snap?.savedAsReceipt, commandId == nil || receipt.commandId == commandId {
                _ = try? await driver.close()
                return await finalizeSavedAsViewRecord(
                    receipt.record,
                    sourceViewId: sourceViewId,
                    preferredLayout: preferredLayout
                )
            }
            if case .reconcileReceiptOnly = mode, snap?.pendingSaveAs == nil {
                clearPendingSaveAsSource(sourceViewId)
                _ = try? await driver.close()
                return nil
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
                    case let .savedAsNewView(id, itemId, record, _) where (commandId == nil || id == commandId) && itemId == record.itemId:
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

        // P1-4 / P1-01: Observe `ViewEditorSnapshot` immediately so deterministic `SaveFailed` OR
        // receipt-only `ConfirmedNotApplied` / `Unknown` settles without hanging for the 5s timeout!
        let isReceiptOnly: Bool = {
            if case .reconcileReceiptOnly = mode { return true }
            return false
        }()
        let stateErrorTask = Task<SaveAsWaitOutcome?, Never> {
            do {
                for try await envelope in statesStream {
                    guard let snap = try? UiJson.decode(ViewEditorSnapshot.self, from: envelope.json) else { continue }
                    if let receipt = snap.savedAsReceipt, commandId == nil || receipt.commandId == commandId {
                        return .saved(receipt.record)
                    }
                    if case let .error(err) = snap.phase { return .failed(err) }
                    if isReceiptOnly,
                       envelope.revision > dispatchRevision,
                       snap.savedAsReceipt == nil,
                       snap.phase == .editing,
                       let pending = snap.pendingSaveAs,
                       commandId == nil || pending.commandId == commandId
                    {
                        return .unresolvedPending(reason: pending.reason)
                    }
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

        let snapshotBeforeClose: ViewEditorSnapshot? = (try? driver.snapshot())
            .flatMap { try? UiJson.decode(ViewEditorSnapshot.self, from: $0.json) }
        let pendingBeforeClose = Self.editorHasPendingSaveAs(driver)

        _ = try? await driver.close()

        if let receipt = snapshotBeforeClose?.savedAsReceipt, commandId == nil || receipt.commandId == commandId {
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

        case .unresolvedPending:
            // P1-01: Receipt reconciliation confirmed the mutation was not applied (or remains
            // uncertain). Preserve pending source for explicit user-triggered retry without
            // auto-creating a view or reporting a false timeout error.
            if pendingBeforeClose {
                markPendingSaveAsSource(sourceViewId)
            } else {
                clearPendingSaveAsSource(sourceViewId)
            }
            return nil

        case let .blocked(message):
            clearPendingSaveAsSource(sourceViewId)
            recordError(UiError(code: .invalidArgument, message: message))
            return nil

        case let .failed(err):
            if pendingBeforeClose {
                markPendingSaveAsSource(sourceViewId)
            } else {
                clearPendingSaveAsSource(sourceViewId)
            }
            recordError(err)
            return nil

        case .timedOut:
            if case let .error(err) = snapshotBeforeClose?.phase {
                if pendingBeforeClose {
                    markPendingSaveAsSource(sourceViewId)
                } else {
                    clearPendingSaveAsSource(sourceViewId)
                }
                recordError(err)
                return nil
            }
            if !pendingBeforeClose {
                clearPendingSaveAsSource(sourceViewId)
                recordError(UiError(code: .outcomeUnknown, message: "Save As ended without a matching command receipt."))
                return nil
            }
            markPendingSaveAsSource(sourceViewId)
            recordError(UiError(
                code: .deadlineExceeded,
                message: "Save As timed out — pending command preserved in SQLite journal for reconciliation."
            ))
            return nil

        case .cancelled:
            if pendingBeforeClose {
                markPendingSaveAsSource(sourceViewId)
            }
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
        if observedInspectorPanes[paneId] == nil {
            await reconcileAndSyncPanes()
        }
        guard observedInspectorPanes[paneId] != nil else { return inspectorSnapshots[paneId] }
        do {
            let json = try UiJson.encode(intent)
            let decisionJson = try await coordinatorDriver.dispatchInspectorJson(paneId: paneId, intentJson: json)
            await revisionBarrier.awaitDecision(
                streamKey: "inspector:\(paneId)",
                decisionJson: decisionJson,
                currentWatermark: { self.inspectorWatermarks[paneId] ?? EnvelopeWatermark() }
            )
            if let decision = try? UiJson.decode(UiDispatchDecisionWire.self, from: decisionJson) {
                for rawFact in decision.factsJson {
                    if let factObj = try? UiJson.decode(InspectorFactEvent.self, from: rawFact),
                       case let .writeRejected(actionKey, reason) = factObj
                    {
                        lastErrorMessage = reason
                        for observer in inspectorWriteRejectedObservers[paneId, default: [:]].values {
                            observer(actionKey, reason)
                        }
                    }
                }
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
            let decisionJson = try await coordinatorDriver.dispatchActionJson(intentJson: json)
            await revisionBarrier.awaitDecision(
                streamKey: "actionCenter",
                decisionJson: decisionJson,
                currentWatermark: { self.actionCenterWatermark }
            )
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
        if observedMediaPanes[paneId] == nil {
            await reconcileAndSyncPanes()
        }
        guard observedMediaPanes[paneId] != nil else { return mediaStageSnapshots[paneId] }
        do {
            let json = try UiJson.encode(intent)
            let decisionJson = try await coordinatorDriver.dispatchMediaStageJson(paneId: paneId, intentJson: json)
            await revisionBarrier.awaitDecision(
                streamKey: "media:\(paneId)",
                decisionJson: decisionJson,
                currentWatermark: { self.mediaStageWatermarks[paneId] ?? EnvelopeWatermark() }
            )
            return mediaStageSnapshots[paneId]
        } catch {
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    /// Arms a pending restored pause position on the coordinator media stage so transient `0` cannot clobber it (B05).
    @discardableResult
    func armMediaStageRestorePosition(paneId: String, positionMs: UInt64) async -> MediaStageSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return mediaStageSnapshots[paneId] }
        if observedMediaPanes[paneId] == nil {
            await reconcileAndSyncPanes()
        }
        guard observedMediaPanes[paneId] != nil else { return mediaStageSnapshots[paneId] }
        do {
            let decisionJson = try await coordinatorDriver.mediaStageArmRestorePosition(
                paneId: paneId,
                positionMs: positionMs
            )
            await revisionBarrier.awaitDecision(
                streamKey: "media:\(paneId)",
                decisionJson: decisionJson,
                currentWatermark: { self.mediaStageWatermarks[paneId] ?? EnvelopeWatermark() }
            )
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
        guard observedMediaPanes[paneId] != nil else { return mediaStageSnapshots[paneId] }
        do {
            let decisionJson = try await coordinatorDriver.mediaStageRestorePositionSettled(
                paneId: paneId,
                mediaGeneration: mediaGeneration,
                positionMs: positionMs
            )
            await revisionBarrier.awaitDecision(
                streamKey: "media:\(paneId)",
                decisionJson: decisionJson,
                currentWatermark: { self.mediaStageWatermarks[paneId] ?? EnvelopeWatermark() }
            )
            return mediaStageSnapshots[paneId]
        } catch {
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    @discardableResult
    func completeMediaStageWork(paneId: String, task: HostTask, reply: MediaStageReply) async -> MediaStageSnapshot? {
        guard observedMediaPanes[paneId] != nil else { return mediaStageSnapshots[paneId] }
        if case .backendClosed = reply {
            mediaDrainStates[paneId, default: MediaDrainState()].backendCloseSubmitted = true
        }
        do {
            let json = try submittedMediaReplies[task] ?? UiJson.encode(reply)
            submittedMediaReplies[task] = json
            let outcome = try await coordinatorDriver.submitMediaStageWorkTwoPhase(paneId: paneId, task, replyJson: json)
            if let reconciled = outcome.state {
                applyMediaStageEnvelope(paneId: paneId, envelope: reconciled.snapshot)
            }
            if outcome.disposition != .retired {
                _ = try coordinatorDriver.acknowledgeMediaStageWork(paneId: paneId, task: task.native)
            }
            submittedMediaReplies.removeValue(forKey: task)
            return mediaStageSnapshots[paneId]
        } catch {
            if (try? coordinatorDriver.mediaStageWorkDisposition(paneId: paneId, task: task.native)) == .retired {
                submittedMediaReplies.removeValue(forKey: task)
                return mediaStageSnapshots[paneId]
            }
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    func shouldExecuteMediaWork(paneId: String, task: HostTask) async -> Bool {
        guard observedMediaPanes[paneId] != nil else { return false }
        do {
            if let json = submittedMediaReplies[task] {
                let outcome = try await coordinatorDriver.submitMediaStageWorkTwoPhase(paneId: paneId, task, replyJson: json)
                if let reconciled = outcome.state {
                    applyMediaStageEnvelope(paneId: paneId, envelope: reconciled.snapshot)
                }
                if outcome.disposition != .retired {
                    _ = try coordinatorDriver.acknowledgeMediaStageWork(paneId: paneId, task: task.native)
                }
                submittedMediaReplies.removeValue(forKey: task)
                return false
            }
            return try coordinatorDriver.mediaStageWorkDisposition(paneId: paneId, task: task.native) == .outstanding
        } catch {
            if (try? coordinatorDriver.mediaStageWorkDisposition(paneId: paneId, task: task.native)) == .retired {
                submittedMediaReplies.removeValue(forKey: task)
                return false
            }
            recordError(error)
            return false
        }
    }

    func pendingMediaStageWork(paneId: String) -> [PendingMediaStageWork] {
        guard observedMediaPanes[paneId] != nil,
              let json = try? coordinatorDriver.mediaStagePendingWorkJson(paneId: paneId),
              let list = try? UiJson.decode([PendingMediaStageWork].self, from: json)
        else {
            return mediaStageSnapshots[paneId]?.pendingWork ?? []
        }
        return list
    }

    // A reused stage can still carry its original title after the workspace was renamed.
    func workspaceBinding(for target: MediaOpenTarget, tabId: String, paneId: String) -> MediaPaneBinding {
        let binding = target.asPaneBinding
        guard let selected = workspaceSnapshot?.tabs[tabId]?.root.findPane(paneId)?.mediaState?.binding,
              selected.title != binding.title, selected.matchesTarget(binding)
        else { return binding }
        return target.paneBinding(title: selected.title)
    }

    /// Synchronizes explicit media stage state (`binding`, `media_kind`, `position_ms`, `is_playing`,
    /// `activate_audio`) into `WorkspaceSession` via the coordinator (B04/B05).
    @discardableResult
    func syncMediaStageToWorkspace(
        paneId: String,
        tabId: String,
        activateAudio: Bool
    ) async -> WorkspaceSnapshot? {
        guard !isClosed, !isAuthorizationRevoked, !tabId.isEmpty else { return workspaceSnapshot }
        guard let snap = mediaStageSnapshots[paneId], let target = snap.currentTarget else {
            return workspaceSnapshot
        }
        // Mirror Rust to_workspace_stage_update while the player holds its final frame.
        let ended = snap.playbackState == .ended
        return await dispatchWorkspace(.updateMediaStageState(
            tabId: tabId,
            paneId: paneId,
            mediaGeneration: snap.mediaGeneration,
            binding: workspaceBinding(for: target, tabId: tabId, paneId: paneId),
            mediaKind: target.mediaKind,
            positionMs: ended ? 0 : (snap.restorePendingPositionMs ?? snap.positionMs),
            isPlaying: snap.playbackState == .playing,
            activateAudio: activateAudio,
            positionIsExplicit: ended || snap.positionIsExplicit,
            restorePending: snap.restorePendingPositionMs != nil
        ))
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
            let decisionJson = try await coordinatorDriver.dispatchThumbnailsJson(intentJson: json)
            await revisionBarrier.awaitDecision(
                streamKey: "thumbnails",
                decisionJson: decisionJson,
                currentWatermark: { self.thumbnailWatermark }
            )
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

    private func handleThumbnailFact(_ fact: UiFactEvent, expectedInstanceId: String) {
        guard fact.kind == "delivery_gap" || fact.kind.hasPrefix("work.") else { return }
        if fact.kind == "delivery_gap", closeTask == nil {
            if let recovered = try? coordinatorDriver.recoverThumbnailsStreamFromGap(expectedInstanceId: expectedInstanceId) {
                attachThumbnailsStream(observed: recovered)
            } else {
                Task { @MainActor [weak self] in await self?.reconcileThumbnails() }
            }
            return
        }
        do {
            applyThumbnailEnvelope(try coordinatorDriver.thumbnailsSnapshotEnvelope())
        } catch {
            if !isClosed { recordError(error) }
        }
    }

    private func reconcileThumbnails() async {
        do {
            let state = try await coordinatorDriver.reconcileThumbnailsWork()
            guard !Task.isCancelled else { return }
            applyThumbnailEnvelope(state.snapshot)
            var undelivered = Set(deliveredThumbnailReplies.keys)
            var readyToAck: [(HostTask, UiTaskRef)] = []
            for task in state.unacknowledged {
                let identity = task.hostTask
                undelivered.remove(identity)
                guard activeThumbnailTasks[identity] == nil else { continue }
                do {
                    guard try coordinatorDriver.thumbnailsWorkDisposition(task: task) == .accepted else { continue }
                    guard deliveredThumbnailReplies[identity] != nil else {
                        throw UiError(code: .outcomeUnknown, message: "Thumbnail ownership requires reconciliation")
                    }
                    if let staged = stagedThumbnails.removeValue(forKey: identity) {
                        adoptThumbnail(staged)
                    }
                    readyToAck.append((identity, task))
                } catch {
                    if !isClosed { recordError(error) }
                }
            }
            if !readyToAck.isEmpty {
                do {
                    _ = try coordinatorDriver.acknowledgeThumbnailBatch(tasks: readyToAck.map(\.1))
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
                guard closeTask == nil, !isAuthorizationRevoked else { return }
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
            if Task.isCancelled || isClosed {
                stagedThumbnails.removeValue(forKey: identity)
                return
            }
            let failure: UiError
            switch error {
            case MediaError.Busy, LibraryError.Busy, ComicError.Busy:
                // The Rust window owns the retry limit and rejects retired requests.
                failure = UiError(code: .resourceExhausted, message: "Thumbnail capacity is busy.", retryable: true)
            default:
                failure = (error as? UiError) ?? UiError(code: .internal, message: error.localizedDescription)
            }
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
            let outcome = try await coordinatorDriver.submitThumbnailWork(identity, replyJson: replyJson)
            if let reconciled = outcome.state {
                applyThumbnailEnvelope(reconciled.snapshot)
            }
            let staged = stagedThumbnails.removeValue(forKey: identity)
            if outcome.disposition != .retired {
                if let latest = try? coordinatorDriver.thumbnailsSnapshotEnvelope() {
                    applyThumbnailEnvelope(latest)
                }
                if let staged { adoptThumbnail(staged) }
                let requiresTwoPhase: Bool
                switch reply {
                case .leaseReleased, .cacheEvicted:
                    requiresTwoPhase = true
                case .decoded, .decodeFailed:
                    requiresTwoPhase = (try? coordinatorDriver.thumbnailsWorkDisposition(task: identity.native)) == .accepted
                }
                if requiresTwoPhase {
                    _ = try coordinatorDriver.acknowledgeThumbnailBatch(tasks: [identity.native])
                }
            }
            deliveredThumbnailReplies.removeValue(forKey: identity)
        } catch {
            // Keep the exact result until the owner resolves the handoff. Never decode twice.
            if let status = try? coordinatorDriver.thumbnailsWorkDisposition(task: identity.native), status == .retired {
                stagedThumbnails.removeValue(forKey: identity)
                deliveredThumbnailReplies.removeValue(forKey: identity)
            } else {
                recordError(error)
            }
        }
    }

    static func decodeStillThumbnail(media: TroveMediaSession, maxEdge: UInt32) async throws -> CGImage {
        let source = try await withTaskCancellationHandler {
            try Task.checkCancellation()
            return try await media.openThumbnailImage()
        } onCancel: {
            _ = try? media.command(command: .close)
        }
        let pipeline: AppleImagePipeline
        do {
            pipeline = try AppleImagePipeline(media: source)
        } catch {
            try await source.close().requireSuccess()
            throw error
        }
        guard let raster = try await pipeline.decodeThumbnail(maxEdge: maxEdge) else {
            throw UiError(code: .unsupported, message: "Thumbnail decode produced no raster surface")
        }
        return raster
    }

    private func decodeLibraryThumbnail(library: TroveLibrary, request: ThumbnailRequest) async throws -> (CGImage, UInt64) {
        let maxEdge: UInt32
        switch request.key.pixelTier {
        case .small: maxEdge = 160
        case .medium: maxEdge = 320
        case .large: maxEdge = 640
        }
        let video = request.key.derivationKind == .videoPoster
        let openTarget = LibraryMediaOpenTarget(
            itemId: request.fileId,
            entryId: request.fileId,
            displayName: request.fileId,
            expectedHash: request.key.fileHash,
            expectedSize: request.expectedSize,
            mediaType: video ? "video/*" : "application/octet-stream"
        )
        try Task.checkCancellation()
        let libMedia = try await library.openThumbnailTarget(target: openTarget)
        @MainActor func decode() async throws -> CGImage {
            try Task.checkCancellation()
            if video {
                return try await VideoPosterDecoder.decode(media: libMedia.media(), maxEdge: maxEdge)
            }
            return try await Self.decodeStillThumbnail(media: libMedia.media(), maxEdge: maxEdge)
        }
        let image: CGImage
        do {
            image = try await decode()
        } catch {
            try await libMedia.close()
            throw error
        }
        try await libMedia.close()
        return (image, UInt64(image.bytesPerRow) * UInt64(image.height))
    }

    @discardableResult
    func dispatchConnection(_ intent: ConnectionIntent) async -> ConnectionSnapshot? {
        await sendConnectionIntent(intent)
    }

    private func sendConnectionIntent(_ intent: some Encodable) async -> ConnectionSnapshot? {
        guard !isClosed else { return connectionSnapshot }
        do {
            let json = try UiJson.encode(intent)
            let decisionJson = try await coordinatorDriver.dispatchConnectionJson(intentJson: json)
            await revisionBarrier.awaitDecision(
                streamKey: "connection",
                decisionJson: decisionJson,
                currentWatermark: { self.connectionWatermark }
            )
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
            await bindOnlineMedia()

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
            await bindOnlineMedia()
            for sessionId in Array(viewSnapshots.keys) {
                _ = await dispatchView(sessionId: sessionId, .setReadOnlyCeiling(readOnly: readOnly))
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
            await bindOnlineMedia()
            for sessionId in Array(viewSnapshots.keys) {
                _ = await dispatchView(sessionId: sessionId, .setWriteAuthorization(canWriteViews: canWriteViews))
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
            let confirmed = try await coordinatorDriver.connectionPollRemoteWatermarks()
            if let env = try? coordinatorDriver.connectionSnapshotEnvelope() {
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

        if driver is PortableManagementSessionDriver,
           let observed = try? driver.observeStatesStream()
        {
            applyManagementEnvelope(observed.initialEnvelope(), generation: generation)
            var tasks: [Task<Void, Never>] = []
            if let updates = try? observed.updates() {
                tasks.append(Task { @MainActor [weak self] in
                    defer { self?.revisionBarrier.finish(streamKey: "management") }
                    do {
                        for try await envelope in updates {
                            guard let self, !Task.isCancelled, !self.isClosed, !self.isAuthorizationRevoked,
                                  self.managementAttachmentGeneration == generation else { break }
                            self.applyManagementEnvelope(envelope, generation: generation)
                        }
                    } catch {
                        if !Task.isCancelled { self?.recordError(error) }
                    }
                })
            }
            if let facts = try? observed.facts() {
                tasks.append(Task { @MainActor [weak self] in
                    do {
                        for try await fact in facts where fact.kind == "delivery_gap" {
                            guard let self, !Task.isCancelled, !self.isClosed, !self.isAuthorizationRevoked,
                                  self.managementAttachmentGeneration == generation else { break }
                            if let current = try? driver.snapshot() {
                                self.applyManagementEnvelope(current, generation: generation)
                            }
                        }
                    } catch {}
                })
            }
            managementTasks = tasks
            return
        }

        if let initial = try? driver.snapshot() {
            applyManagementEnvelope(initial, generation: generation)
        }

        let frames = driver.rowUpdates()
        let stateTask = Task { @MainActor [weak self] in
            defer { self?.revisionBarrier.finish(streamKey: "management") }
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
        defer { revisionBarrier.notify(streamKey: "management", envelope: envelope) }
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

    private func finishManagementDispatch(
        driver: any UiManagementDriver,
        envelope: UiSnapshotEnvelope,
        generation: UInt64
    ) async -> ManagementSnapshot? {
        guard generation == managementAttachmentGeneration else { return managementSnapshot }
        if driver is PortableManagementSessionDriver {
            let decision = UiDispatchDecisionWire(
                admission: "applied",
                instanceId: envelope.instanceId,
                sequence: envelope.sequence,
                revision: envelope.revision,
                viewRevision: envelope.viewRevision,
                pendingRevision: envelope.pendingRevision,
                eventCursor: envelope.eventCursor
            )
            if let decisionJson = try? UiJson.encode(decision) {
                await revisionBarrier.awaitDecision(
                    streamKey: "management",
                    decisionJson: decisionJson,
                    currentWatermark: { self.managementWatermark }
                )
            }
        } else {
            applyManagementEnvelope(envelope, generation: generation)
        }
        return managementSnapshot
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
            return await finishManagementDispatch(driver: driver, envelope: envelope, generation: generation)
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
            return await finishManagementDispatch(driver: driver, envelope: envelope, generation: generation)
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
            return await finishManagementDispatch(driver: driver, envelope: envelope, generation: generation)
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
            return await finishManagementDispatch(driver: driver, envelope: envelope, generation: generation)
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
            return await finishManagementDispatch(driver: driver, envelope: envelope, generation: generation)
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
            return await finishManagementDispatch(driver: driver, envelope: envelope, generation: generation)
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
            return await finishManagementDispatch(driver: driver, envelope: envelope, generation: generation)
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
            return await finishManagementDispatch(driver: driver, envelope: envelope, generation: generation)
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
        let allowPublish = canPublishMounts ?? self.canPublishMounts
        if let factory = viewEditorDriverFactory {
            return try await factory(existingViewId, allowPublish)
        }
        return try await appDriver.openViewEditorDriver(existingViewId: existingViewId, canPublishMounts: allowPublish)
    }

    // MARK: - Cross-Session Fact Handling & Real 4-Tuple Host Directives

    private func handleWorkspaceFact(_ fact: UiFactEvent, expectedInstanceId: String) async {
        guard fact.kind.hasPrefix("work.") || fact.kind == "delivery_gap" else { return }
        if fact.kind == "delivery_gap", closeTask == nil {
            if let recovered = try? coordinatorDriver.recoverWorkspaceStreamFromGap(expectedInstanceId: expectedInstanceId) {
                attachWorkspaceStream(observed: recovered)
            }
        }
        do {
            let state = try await coordinatorDriver.reconcileWorkspaceWork()
            applyWorkspaceEnvelope(state.snapshot)
            for task in state.unacknowledged {
                let identity = task.hostTask
                guard submittedWorkspaceReplies[identity] != nil else { continue }
                _ = try coordinatorDriver.acknowledgeWorkspaceWork(task: task)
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
                        guard try coordinatorDriver.workspaceWorkDisposition(task: identity.native) == .outstanding else {
                            pendingWorkspaceWork.removeFirst()
                            continue
                        }
                        switch pending.work {
                        case let .cloneViewSession(_, toSessionId, context):
                            // Rust `reconcile_panes()` spawns cloned view panes AND settles this directive internally.
                            await reconcileAndSyncPanes()
                            let stillOutstanding = (try? coordinatorDriver.workspaceWorkDisposition(task: identity.native)) == .outstanding
                            if !stillOutstanding {
                                pendingWorkspaceWork.removeAll { $0.identity == identity }
                                continue
                            }
                            if let searchQuery = context.searchQuery, !searchQuery.isEmpty {
                                await restoreSearchContextIfNeeded(
                                    sessionId: toSessionId,
                                    searchQuery: searchQuery,
                                    selection: context.selection,
                                    anchor: context.anchor
                                )
                            }
                            let reply = try WorkspaceCompletion(pending.work, error: nil)
                            submittedWorkspaceReplies[identity] = try UiJson.encode(reply)

                        case let .drainTabResources(_, paneIds, _, mediaPaneIds):
                            // P1-05: Coordinator owns `DrainTabResources` settlement exclusively — host MUST
                            // NEVER construct or submit a `tab_drained` completion. Begin concrete retirement
                            // for affected media panes and reconcile topology so Rust observes real drain.
                            for mediaPaneId in Set(mediaPaneIds).union(paneIds) {
                                if mediaParticipants[mediaPaneId] != nil || retiringMediaParticipants[mediaPaneId] != nil {
                                    retainMediaParticipantForRetirement(paneId: mediaPaneId)
                                    retiringMediaParticipants[mediaPaneId]?.beginMediaClose()
                                }
                            }
                            await reconcileAndSyncPanes()
                            pendingWorkspaceWork.removeAll { $0.identity == identity }
                            continue

                        case let .drainAllSessions(paneIds, _, mediaPaneIds):
                            // P1-05: Coordinator owns `DrainAllSessions` settlement exclusively (`CloseBarrier`
                            // Stage 4) — host MUST NEVER construct or submit an `all_sessions_drained` completion.
                            for mediaPaneId in Set(mediaPaneIds).union(paneIds) {
                                if mediaParticipants[mediaPaneId] != nil || retiringMediaParticipants[mediaPaneId] != nil {
                                    retainMediaParticipantForRetirement(paneId: mediaPaneId)
                                    retiringMediaParticipants[mediaPaneId]?.beginMediaClose()
                                }
                            }
                            pendingWorkspaceWork.removeAll { $0.identity == identity }
                            continue

                        case .persistWorkspace, .unknown:
                            // Coordinator-owned / non-host directive: never fabricate a host completion.
                            pendingWorkspaceWork.removeAll { $0.identity == identity }
                            continue

                        default:
                            var failure: UiError?
                            do { try await executeWorkspaceWorkDirective(pending) }
                            catch {
                                recordError(error)
                                failure = (error as? UiError) ?? UiError(code: .internal, message: error.localizedDescription)
                            }
                            let reply = try WorkspaceCompletion(pending.work, error: failure)
                            submittedWorkspaceReplies[identity] = try UiJson.encode(reply)
                        }
                    }
                    guard let json = submittedWorkspaceReplies[identity] else { return }
                    let outcome = try await coordinatorDriver.submitWorkspaceWorkTwoPhase(identity, replyJson: json)
                    if let reconciled = outcome.state {
                        applyWorkspaceEnvelope(reconciled.snapshot)
                    }
                    if outcome.disposition != .retired {
                        _ = try coordinatorDriver.acknowledgeWorkspaceWork(task: identity.native)
                    }
                    submittedWorkspaceReplies.removeValue(forKey: identity)
                    pendingWorkspaceWork.removeAll { $0.identity == identity }
                } catch {
                    if (try? coordinatorDriver.workspaceWorkDisposition(task: identity.native)) == .retired {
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

    private func executeWorkspaceWorkDirective(_ pending: PendingWorkspaceWork) async throws {
        switch pending.work {
        case let .muteAudioPane(paneId):
            // 3A-P1-3: Strictly await native mute completion BEFORE any subsequent apply_audio_state directive!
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
            guard !isBackgrounded, !isAuthorizationRevoked else {
                throw UiError(code: .failedPrecondition, message: "Audio resume is not permitted")
            }
            audioEventLog.append(.resumeMediaPane(paneId: paneId, positionMs: positionMs))
            mediaParticipants[paneId]?.value?.resumeMediaFromWorkspace(positionMs: positionMs)

        case let .openMediaInPane(tabId, paneId, media):
            await reconcileAndSyncPanes()
            guard !isAuthorizationRevoked, !isClosed else {
                throw UiError(code: .unauthenticated, message: "Media access revoked")
            }
            // Reconciliation can suspend across another selection or tab retirement.
            guard try coordinatorDriver.workspaceWorkDisposition(task: pending.identity.native) == .outstanding,
                  let selected = workspaceSnapshot?.tabs[tabId]?.root.findPane(paneId)?.mediaState?.binding,
                  selected.matchesTarget(media)
            else { return }
            if mediaStageSnapshots[paneId]?.currentTarget?.asPaneBinding.matchesTarget(selected) == true {
                // A burst can return to the displayed item without a new stage frame.
                await syncMediaStageToWorkspace(paneId: paneId, tabId: tabId, activateAudio: false)
            } else {
                await mediaParticipants[paneId]?.value?.openMediaSequenceFromWorkspace(
                    .flat(items: [selected.workspaceTarget(tabId: tabId)]),
                    groupIndex: 0, memberIndex: 0, tabId: tabId
                )
            }

        case .cloneViewSession, .drainTabResources, .drainAllSessions, .persistWorkspace, .unknown:
            break
        }
    }

    private func handleViewFact(paneId: String, sessionId: String, expectedInstanceId: String, fact: UiFactEvent) async {
        switch fact.kind {
        case "delivery_gap":
            guard closeTask == nil, observedViewPanes[paneId]?.instanceId == expectedInstanceId else { return }
            if let rows = try? coordinatorDriver.recoverViewRowsStreamFromGap(paneId: paneId, expectedInstanceId: expectedInstanceId) {
                let pane = try? coordinatorDriver.recoverViewPaneStreamFromGap(paneId: paneId, expectedInstanceId: expectedInstanceId)
                if let old = observedViewPanes.removeValue(forKey: paneId) {
                    old.tasks.forEach { $0.cancel() }
                }
                attachViewPaneStreams(paneId: paneId, sessionId: sessionId, observedRows: rows, observedPane: pane)
            }

        case "action_requested":
            if let requested = try? UiJson.decode(ViewActionRequestedFact.self, from: fact.json) {
                consumedViewActionRequests.append(requested)
                for observer in viewActionRequestedObservers.values {
                    observer(requested)
                }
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
            await handleAuthorizationRevoked(reason: "View authorization revoked")

        case "sort_rejected":
            if let rejected = try? UiJson.decode(SortRejectedFact.self, from: fact.json) {
                recordError(rejected.error)
            }

        default:
            break
        }
    }

    private func handleInspectorFact(paneId: String, expectedInstanceId: String, fact: UiFactEvent) async {
        if fact.kind == "delivery_gap" {
            guard closeTask == nil, observedInspectorPanes[paneId]?.instanceId == expectedInstanceId else { return }
            if let recovered = try? coordinatorDriver.recoverInspectorStreamFromGap(paneId: paneId, expectedInstanceId: expectedInstanceId) {
                if let old = observedInspectorPanes.removeValue(forKey: paneId) {
                    old.tasks.forEach { $0.cancel() }
                }
                attachInspectorPaneStream(paneId: paneId, observed: recovered)
            }
            return
        }
        if fact.kind == "write_rejected",
           let decoded = try? UiJson.decode(InspectorFactEvent.self, from: fact.json),
           case let .writeRejected(actionKey, reason) = decoded
        {
            lastErrorMessage = reason
            for observer in inspectorWriteRejectedObservers[paneId, default: [:]].values {
                observer(actionKey, reason)
            }
        }
    }

    private func handleActionCenterFact(_ fact: UiFactEvent, expectedInstanceId: String) async {
        switch fact.kind {
        case "delivery_gap":
            guard closeTask == nil else { return }
            if let recovered = try? coordinatorDriver.recoverActionCenterStreamFromGap(expectedInstanceId: expectedInstanceId) {
                attachActionCenterStream(observed: recovered)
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
            // Rating broadcasts (`work_rating_committed` -> inspectors & views) are owned by
            // Rust coordinator declarative R2 bridges.
            break
        }
    }

    private func handleConnectionFact(_ fact: UiFactEvent, expectedInstanceId: String) async {
        if fact.kind == "delivery_gap" {
            guard closeTask == nil else { return }
            if let recovered = try? coordinatorDriver.recoverConnectionStreamFromGap(expectedInstanceId: expectedInstanceId) {
                attachConnectionStream(observed: recovered)
            }
            return
        }
        if fact.kind == "authorization_revoked" {
            let reason = (try? UiJson.decode([String: String].self, from: fact.json))?["reason"]
                ?? "Authorization revoked"
            await handleAuthorizationRevoked(reason: reason)
        }
    }

    /// 3A-P0-1 & 3B-P0-4: Immediately invalidates ALL views, inspectors, view editors, management state,
    /// thumbnails, and detaches/drains all protected media surfaces on authorization revocation.
    func handleAuthorizationRevoked(reason: String) async {
        guard !isAuthorizationRevoked else { return }
        isAuthorizationRevoked = true
        onlineMedia = nil
        discardAdjacentImages()
        pendingReconcileTask?.cancel()
        pendingReconcileTask = nil
        mediaStageSnapshots.removeAll()
        var participantsToDetach = retiringMediaParticipants
        for (paneId, weakRef) in mediaParticipants {
            if let participant = weakRef.value {
                participantsToDetach[paneId] = participant
            }
        }
        for participant in participantsToDetach.values {
            participant.detachProtectedMediaForAuthRevocation()
        }

        // 1. Clear views catalog.
        viewsCatalog = .init()
        for observer in viewsCatalogObservers.values {
            observer(viewsCatalog)
        }

        // 2. Immediately push empty permissionDenied snapshots and detach View pane streams.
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
        for (paneId, entry) in observedViewPanes {
            entry.tasks.forEach { $0.cancel() }
            revisionBarrier.finish(streamKey: "view:\(paneId)")
        }
        observedViewPanes.removeAll()
        viewWatermarks.removeAll()

        for participant in participantsToDetach.values {
            await participant.stopAudioTrackImmediately()
        }
        do { try await uiApp?.revokeOnlineMedia() } catch { recordError(error) }

        // 3. Clear and detach Inspector pane streams.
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
        for (paneId, entry) in observedInspectorPanes {
            entry.tasks.forEach { $0.cancel() }
            revisionBarrier.finish(streamKey: "inspector:\(paneId)")
        }
        observedInspectorPanes.removeAll()
        inspectorWatermarks.removeAll()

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
        _ = try? coordinatorDriver.revokeScopedSource(sourceLabel: reason)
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

        // 7. Close active media panes via coordinator (keeping media observation streams alive to drain!).
        if let activeClose = closeTask {
            // If cooperative close is already draining reads/media, join it so revocation
            // never returns before drain completes and never double-closes media stages.
            _ = await activeClose.value
        } else {
            for (paneId, participant) in participantsToDetach {
                retiringMediaParticipants[paneId] = participant
                participant.beginMediaClose()
            }
            for paneId in Set(participantsToDetach.keys).union(observedMediaPanes.keys).sorted() {
                _ = await dispatchMediaStage(paneId: paneId, .close)
            }
        }

        for observer in authRevokedObservers.values {
            observer(reason)
        }
    }

    private func handleMediaStageFact(paneId: String, expectedInstanceId: String, fact: UiFactEvent) {
        if fact.kind == "delivery_gap" {
            guard observedMediaPanes[paneId]?.instanceId == expectedInstanceId else { return }
            Task { @MainActor [weak self] in
                guard let self else { return }
                if self.closeTask == nil,
                   let recovered = try? self.coordinatorDriver.recoverMediaStageStreamFromGap(paneId: paneId, expectedInstanceId: expectedInstanceId)
                {
                    if let old = self.observedMediaPanes.removeValue(forKey: paneId) {
                        old.tasks.forEach { $0.cancel() }
                    }
                    self.attachMediaPaneStream(paneId: paneId, observed: recovered)
                }
                do {
                    let state = try await self.coordinatorDriver.reconcileMediaStageWork(paneId: paneId)
                    if self.observedMediaPanes[paneId]?.instanceId == expectedInstanceId {
                        self.applyMediaStageEnvelope(paneId: paneId, envelope: state.snapshot)
                    }
                    for task in state.unacknowledged {
                        let id = task.hostTask
                        if self.submittedMediaReplies[id] != nil {
                            _ = try self.coordinatorDriver.acknowledgeMediaStageWork(paneId: paneId, task: task)
                            self.submittedMediaReplies.removeValue(forKey: id)
                        }
                    }
                } catch { self.recordError(error) }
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
            if pending.isNativeDrainWork,
               retiringMediaParticipants[paneId] == nil,
               mediaParticipants[paneId]?.value == nil
            {
                autoSettleUnmountedMediaDrainWork(paneId: paneId, pendingWork: [pending])
                return
            }
            for observer in mediaWorkObservers[paneId, default: [:]].values {
                observer(pending)
            }
        }
    }

    // MARK: - Scene Background / Foreground Lifecycle

    /// Called on `sceneDidEnterBackground`: pauses all mounted media stages and withdraws active audio.
    func pauseAllMediaForBackground() async {
        isBackgrounded = true
        do { try await onlineMedia?.stopDirectoryUpdates() } catch { recordError(error) }
        do { try await onlineMedia?.subscriptions().stopScheduler() } catch { recordError(error) }
        for participant in mediaParticipants.values {
            if let p = participant.value {
                p.pauseMediaFromWorkspace()
                await p.applyMuteAudioImmediately()
            }
        }
        for paneId in Array(observedMediaPanes.keys) {
            _ = await dispatchMediaStage(paneId: paneId, .pause)
        }
    }

    /// Called on `sceneWillEnterForeground` / `sceneDidBecomeActive`:
    /// restores workspace paused (never auto-playing!) and reconciles connection state.
    func restoreFromBackgroundPaused() async {
        guard !Task.isCancelled, !isClosed, closeTask == nil, !isAuthorizationRevoked else { return }
        isBackgrounded = false
        await bindOnlineMedia()
        for participant in mediaParticipants.values {
            participant.value?.pauseMediaFromWorkspace()
        }
        if let driver = managementDriver {
            let generation = managementAttachmentGeneration
            do {
                let envelope = try await driver.refreshSubscriptionClock()
                if !Task.isCancelled, !isBackgrounded, closeTask == nil, managementDriver === driver,
                   !(driver is PortableManagementSessionDriver)
                {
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

    // MARK: - Single Unidirectional Coordinator Close (`coordinator.close()`)

    /// Cooperative shutdown sequence invoked by Catalyst `⌘Q` Quit Trove or teardown:
    /// Retains ONE shared `closeTask` so concurrent/repeated calls join the same drain and receive the REAL `UiCloseReport`.
    func closeAll() async -> UiCloseReport {
        await closeWorkspace().report
    }

    func closeWorkspace() async -> WorkspaceCloseResult {
        if let existing = closeTask {
            return await existing.value
        }
        let task = Task<WorkspaceCloseResult, Never> { @MainActor in
            await self.performCloseAll()
        }
        closeTask = task
        let report = await task.value
        if !isClosed { closeTask = nil }
        return report
    }

    private static func isTerminalMediaClosePhase(_ phase: MediaStageClosePhase?) -> Bool {
        switch phase {
        case .awaitingRustClose, .closed: return true
        default: return false
        }
    }

    private func handleMediaStreamEnded(paneId: String, error: Error?) {
        guard isClosingCoordinator || closeTask != nil else { return }
        if error == nil {
            let drain = mediaDrainStates[paneId]
            let livePhase: MediaStageClosePhase? = (try? coordinatorDriver.mediaStageSnapshotEnvelope(paneId: paneId)).flatMap {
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
        let report = UiCloseReport(clean: false, errors: ["media[\(paneId)]: \(message)"])
        if let cont = mediaCloseRaceContinuation {
            mediaCloseRaceContinuation = nil
            cont.resume(returning: report)
        } else if pendingMediaCloseInterruption == nil {
            pendingMediaCloseInterruption = report
        }
    }

    private func performCloseAll() async -> WorkspaceCloseResult {
        var errors: [String] = []

        // 1. Drain any open View Editor (its SQLite Save-As checkpoint is already durable inside Rust).
        if pendingEditorOperations > 0 {
            await withCheckedContinuation { editorDrain = $0 }
        }
        let editor = presentedEditorDriver
        for invalidate in Array(activeViewEditorInvalidators.values) {
            await invalidate()
        }
        if let editor {
            do {
                let report = try await editor.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("viewEditor: \(error.localizedDescription)")
            }
        }

        // 2. Finish any in-flight pane reconciliation and cancel non-delivered thumbnail decodes,
        //    while keeping observation & host-directive handshakes ALIVE for `coordinatorDriver.close()`!
        pendingReconcileTask?.cancel()
        pendingReconcileTask = nil
        await workspaceWorkTask?.value
        var cancelledThumbnailTasks: [Task<Void, Never>] = []
        for (id, task) in activeThumbnailTasks where deliveredThumbnailReplies[id] == nil {
            task.cancel()
            cancelledThumbnailTasks.append(task)
        }
        for task in cancelledThumbnailTasks {
            await task.value
        }
        await reconcileThumbnails()

        // Flush explicit ended/zero positions on live media stages before shutdown barrier begins.
        if !isAuthorizationRevoked {
            for (paneId, snapshot) in mediaStageSnapshots {
                if snapshot.playbackState == .ended || (snapshot.positionIsExplicit && snapshot.positionMs == 0),
                   let tabId = currentTabId(forPaneId: paneId) ?? workspaceSnapshot?.activeTabId
                {
                    _ = await syncMediaStageToWorkspace(paneId: paneId, tabId: tabId, activateAudio: false)
                }
            }
        }

        // Strongly retain all active media participants so they remain alive and acknowledge
        // every 5-phase close directive emitted during Rust's `CloseBarrier`.
        var allClosingParticipants = retiringMediaParticipants
        for (paneId, weakRef) in mediaParticipants {
            if let participant = weakRef.value {
                allClosingParticipants[paneId] = participant
            }
        }
        for (paneId, participant) in allClosingParticipants {
            retiringMediaParticipants[paneId] = participant
            participant.beginMediaClose()
        }

        #if TROVE_UI_SMOKE
        // Export the unified `RSB1` smoke bundle before coordinator teardown revokes recording.
        await finishSmokeRecording()
        #endif

        // 3. Single unidirectional Rust coordinator close (`CloseBarrier` drains child media 5-phase close,
        //    view/inspector panes, thumbnail two-phase acks, action center, workspace, and connection).
        //    If a child media state stream drops prematurely before terminal close acknowledgement,
        //    end the native close wait immediately with a non-clean error while the driver still owns cleanup.
        isClosingCoordinator = true
        let coordReport: UiCloseReport = await withCheckedContinuation { continuation in
            if let early = pendingMediaCloseInterruption {
                pendingMediaCloseInterruption = nil
                continuation.resume(returning: early)
                return
            }
            mediaCloseRaceContinuation = continuation
            let driver = self.coordinatorDriver
            Task { @MainActor [weak self] in
                let report: UiCloseReport
                do {
                    report = try await driver.close()
                } catch {
                    report = UiCloseReport(clean: false, errors: ["coordinator: \(error.localizedDescription)"])
                }
                if let self, let cont = self.mediaCloseRaceContinuation {
                    self.mediaCloseRaceContinuation = nil
                    cont.resume(returning: report)
                }
            }
        }
        isClosingCoordinator = false
        if !coordReport.clean { errors.append(contentsOf: coordReport.errors) }
        isClosed = true
        mediaStageSnapshots.removeAll()

        // Collect native media participant teardown errors after Rust's close barrier settled.
        for (paneId, participant) in retiringMediaParticipants {
            let participantErrors = participant.finishMediaClose()
            errors.append(contentsOf: participantErrors.map { "media[\(paneId)]: \($0)" })
        }
        retiringMediaParticipants.removeAll()
        mediaParticipants.removeAll()

        for task in Array(activeThumbnailTasks.values) { await task.value }
        await workspaceWorkTask?.value
        for identity in Array(deliveredThumbnailReplies.keys) {
            if (try? coordinatorDriver.thumbnailsWorkDisposition(task: identity.native)) == .retired {
                stagedThumbnails.removeValue(forKey: identity)
                deliveredThumbnailReplies.removeValue(forKey: identity)
            }
        }
        if !stagedThumbnails.isEmpty || !adoptedThumbnails.isEmpty || !deliveredThumbnailReplies.isEmpty {
            errors.append("Thumbnail ownership is unresolved at close")
        }
        stagedThumbnails.removeAll()
        adoptedThumbnails.removeAll()
        for key in Array(visibleLeaseByKey.keys) { removeVisibleThumbnail(key) }

        for task in Array(submittedWorkspaceReplies.keys) {
            if (try? coordinatorDriver.workspaceWorkDisposition(task: task.native)) == .retired {
                submittedWorkspaceReplies.removeValue(forKey: task)
            }
        }
        if !submittedMediaReplies.isEmpty || !submittedWorkspaceReplies.isEmpty {
            errors.append("Native work receipts remain unacknowledged")
        }

        // Stop all stream tasks and release any pending revision waiters now that coordinator closed.
        for (_, entry) in observedViewPanes { entry.tasks.forEach { $0.cancel() } }
        observedViewPanes.removeAll()
        for (_, entry) in observedInspectorPanes { entry.tasks.forEach { $0.cancel() } }
        observedInspectorPanes.removeAll()
        for (_, entry) in observedMediaPanes { entry.tasks.forEach { $0.cancel() } }
        observedMediaPanes.removeAll()
        coordinatorStreamTasks.forEach { $0.cancel() }
        coordinatorStreamTasks.removeAll()
        workspaceStreamTasks.forEach { $0.cancel() }
        workspaceStreamTasks.removeAll()
        actionCenterStreamTasks.forEach { $0.cancel() }
        actionCenterStreamTasks.removeAll()
        connectionStreamTasks.forEach { $0.cancel() }
        connectionStreamTasks.removeAll()
        thumbnailStreams.forEach { $0.cancel() }
        thumbnailStreams.removeAll()
        coreTasks.forEach { $0.cancel() }
        coreTasks.removeAll()
        revisionBarrier.finishAll()

        // 4. Stop management observation streams WITHOUT cancelling running backend jobs.
        let (mgmt, pairedMgmtCloser) = detachManagementStateLocked()
        if let mgmt {
            do {
                let report = try await mgmt.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("management: \(error.localizedDescription)")
            }
        }

        // 5. Close TroveUiApp and all owned / auxiliary TroveLibrary handles (reporting ALL close errors, P1-10).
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
                return WorkspaceCloseResult(errors: errors, library: libReport)
            } catch {
                errors.append("library: \(error.localizedDescription)")
            }
        }

        return WorkspaceCloseResult(errors: errors)
    }

    func presentExternalError(_ error: Error) {
        recordError(error)
    }

    private func recordError(_ error: Error) {
        let message = error.localizedDescription
        lastErrorMessage = message
        // Rust revokes publishers before the mounted workspace finishes draining.
        if closeTask != nil || isClosed, case .Closed? = error as? UiFfiError { return }
        onErrorPresented?(message)
    }
}

#if TROVE_UI_SMOKE
extension UiHostController {
    // Record unified RSB1 bundles through the single Rust coordinator handle.
    private func startSmokeRecording() async {
        guard let launch = SmokeLaunch.current else { return }
        guard launch.workspace == launchConfiguration?.workspaceId else {
            launch.save("error", ["reason": "Mismatched smoke workspace configuration"])
            return
        }
        do {
            try await coordinatorDriver.startUiSmokeRecording()
            smokeRecording = launch
        } catch {
            launch.save("error", ["reason": "Coordinator smoke recording start failed: \(error)"])
        }
    }

    func observeSmokeWindow() {
        guard let launch = smokeRecording else { return }
        coreTasks.append(Task { @MainActor [weak self] in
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
        guard let launch = smokeRecording else { return }
        smokeRecording = nil
        do {
            let bytes = try await coordinatorDriver.finishUiSmokeRecording()
            let output = launch.root.appendingPathComponent("launch-\(launch.launch).rsb1")
            try bytes.write(to: output, options: .atomic)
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
              workspace.activeTab?.root.findPane(pane)?.viewState != nil,
              let viewEnv = try? coordinatorDriver.viewSnapshotEnvelope(paneId: pane)
        else { return nil }
        let inspectorJson = (try? coordinatorDriver.inspectorSnapshotEnvelope(paneId: pane).json) ?? "null"
        let actionsJson = try coordinatorDriver.actionCenterSnapshotEnvelope().json
        return try library.uiSmokeObserveJson(
            viewJson: viewEnv.json,
            inspectorJson: inspectorJson,
            actionsJson: actionsJson
        )
    }
}
#endif
