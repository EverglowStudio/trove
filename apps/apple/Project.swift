import ProjectDescription

let project = Project(
    name: "Trove",
    packages: [.local(path: ".build/RustPackage"), .local(path: ".build/WeftMedia")],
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
            dependencies: [.package(product: "TroveFfiApple"), .package(product: "WeftMediaApple")],
            settings: .settings(base: [
                "SUPPORTS_MACCATALYST": "YES",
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
            sources: [
                "Tests/**",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/MPVNativePlaybackContracts.swift",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/MPVNativeFailureContracts.swift",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/MPVStreamContracts.swift",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/MPVCallbackContracts.swift",
                ".build/WeftMedia/Tests/WeftMediaAppleTests/RangeContracts.swift",
            ],
            dependencies: [.target(name: "Trove"), .package(product: "TroveFfiApple"), .package(product: "WeftMediaApple")]
        ),
    ],
    schemes: [
        .scheme(name: "Trove", buildAction: .buildAction(targets: ["Trove"])),
        .scheme(
            name: "TroveVideoContracts",
            buildAction: .buildAction(targets: ["Trove", "TroveVideoTests"]),
            testAction: .targets(["TroveVideoTests"], configuration: .debug)
        ),
    ]
)
