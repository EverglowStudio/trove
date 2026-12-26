import ProjectDescription

// The native candidate is staged with the verified player dependency and generated bindings.
let liveMedia = Environment.troveLiberika.getBoolean(default: false)
let televisionTargets: [Target] = liveMedia ? [
    .target(
        name: "TroveTV",
        destinations: [.appleTv],
        product: .app,
        bundleId: "studio.everglow.trove",
        deploymentTargets: .tvOS("16.0"),
        infoPlist: .extendingDefault(with: [
            "CFBundleDisplayName": "Trove",
            "NSLocalNetworkUsageDescription": "Trove connects to the media sources you approve.",
            "UIBackgroundModes": ["audio"],
            "UILaunchScreen": [:],
        ]),
        sources: ["TV/**", "Sources/Online/**", "Sources/Images/AppleImagePipeline.swift",
                  "Sources/Images/ImageIODecoder.swift"],
        dependencies: [.package(product: "TroveFfiApple")],
        settings: .settings(base: ["SWIFT_ACTIVE_COMPILATION_CONDITIONS": "$(inherited) TROVE_LIBERIKA"])
    )
] : []

let project = Project(
    name: "Trove",
    packages: [.local(path: ".build/RustPackage")] + (liveMedia ? [] : [.local(path: ".build/WeftMedia")]),
    settings: .settings(base: [
        "SWIFT_VERSION": "6.0",
        "SWIFT_STRICT_CONCURRENCY": "complete",
        "MACOSX_DEPLOYMENT_TARGET": "13.1",
        "CODE_SIGNING_ALLOWED": "NO",
        "CODE_SIGNING_REQUIRED": "NO",
    ]),
    targets: [
        .target(
            name: "Trove",
            destinations: [.iPhone, .iPad, .macCatalyst],
            product: .app,
            bundleId: "studio.everglow.trove",
            deploymentTargets: .iOS("16.0"),
            infoPlist: .extendingDefault(with: [
                "CFBundleDisplayName": "Trove",
                "NSLocalNetworkUsageDescription": "Trove connects to your paired library on your local network to browse and play your files.",
                "UIBackgroundModes": liveMedia ? ["audio"] : [],
                "UILaunchScreen": [:],
                "UIApplicationSceneManifest": [
                    "UIApplicationSupportsMultipleScenes": false,
                    "UISceneConfigurations": [
                        "UIWindowSceneSessionRoleApplication": [
                            [
                                "UISceneConfigurationName": "Default Configuration",
                                "UISceneDelegateClassName": "$(PRODUCT_MODULE_NAME).TroveSceneDelegate",
                            ],
                        ],
                    ],
                ],
            ]),
            sources: ["Sources/**"],
            dependencies: [.package(product: "TroveFfiApple")] + (liveMedia ? [] : [.package(product: "WeftMediaApple")]),
            settings: .settings(base: [
                "SUPPORTS_MACCATALYST": "YES",
                "SWIFT_ACTIVE_COMPILATION_CONDITIONS": liveMedia ? "$(inherited) TROVE_LIBERIKA" : "$(inherited)",
                "DERIVE_MACCATALYST_PRODUCT_BUNDLE_IDENTIFIER": "NO",
            ])
        ),
        .target(
            name: "TroveVideoTests",
            destinations: [.iPhone, .iPad, .macCatalyst],
            product: .unitTests,
            bundleId: "studio.everglow.trove.video-tests",
            deploymentTargets: .iOS("16.0"),
            infoPlist: .default,
            sources: liveMedia ? ["Tests/Media/**"] : [
                "Tests/**",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/MPVNativePlaybackContracts.swift",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/MPVNativeFailureContracts.swift",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/MPVStreamContracts.swift",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/MPVCallbackContracts.swift",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/RangeContracts.swift",
            ],
            dependencies: [.target(name: "Trove"), .package(product: "TroveFfiApple")] +
                (liveMedia ? [] : [.package(product: "WeftMediaApple")]),
            settings: .settings(base: [
                "SWIFT_ACTIVE_COMPILATION_CONDITIONS": liveMedia ? "$(inherited) TROVE_LIBERIKA" : "$(inherited)",
            ])
        ),
    ] + televisionTargets,
    schemes: [
        .scheme(name: "Trove", buildAction: .buildAction(targets: ["Trove"])),
        .scheme(
            name: "TroveVideoContracts",
            buildAction: .buildAction(targets: ["Trove", "TroveVideoTests"]),
            testAction: .targets(["TroveVideoTests"], configuration: .debug)
        ),
    ] + (liveMedia ? [.scheme(name: "TroveTV", buildAction: .buildAction(targets: ["TroveTV"]))] : [])
)
