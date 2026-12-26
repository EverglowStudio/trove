import ProjectDescription

let smoke = Environment.troveUiSmoke.getBoolean(default: false)
let appInfo: InfoPlist = .extendingDefault(with: [
    "UIBackgroundModes": smoke ? [] : ["audio"],
    "CFBundleDisplayName": smoke ? "Trove Smoke" : "Trove",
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
])
let smokeSettings: Settings = .settings(base: [
    "SUPPORTS_MACCATALYST": "YES",
    "DERIVE_MACCATALYST_PRODUCT_BUNDLE_IDENTIFIER": "NO",
    "SWIFT_ACTIVE_COMPILATION_CONDITIONS": "$(inherited) TROVE_UI_SMOKE",
    "ENABLE_APP_SANDBOX": "NO",
])

let project = Project(
    name: "Trove",
    packages: [.local(path: smoke ? ".build/SmokeRustPackage" : ".build/RustPackage")],
    settings: .settings(base: [
        "SWIFT_VERSION": "6.0",
        "SWIFT_STRICT_CONCURRENCY": "complete",
        "MACOSX_DEPLOYMENT_TARGET": "13.1",
        "CODE_SIGNING_ALLOWED": "NO",
        "CODE_SIGNING_REQUIRED": "NO",
    ]),
    targets: smoke ? [
        .target(
            name: "TroveSmoke",
            destinations: [.macCatalyst],
            product: .app,
            bundleId: "studio.everglow.trove.ui-smoke",
            deploymentTargets: .iOS("16.0"),
            infoPlist: appInfo,
            sources: ["Sources/**"],
            dependencies: [.package(product: "TroveFfiApple")],
            settings: smokeSettings
        ),
        .target(
            name: "TroveSmokeTests",
            destinations: [.macCatalyst],
            product: .uiTests,
            bundleId: "studio.everglow.trove.ui-smoke.tests",
            deploymentTargets: .iOS("16.0"),
            infoPlist: .default,
            sources: ["UITests/**", "Sources/UI/SmokeLaunch.swift"],
            dependencies: [.target(name: "TroveSmoke")],
            settings: smokeSettings
        ),
    ] : [
        .target(
            name: "Trove",
            destinations: [.iPhone, .iPad, .macCatalyst],
            product: .app,
            bundleId: "studio.everglow.trove",
            deploymentTargets: .iOS("16.0"),
            infoPlist: appInfo,
            sources: ["Sources/**"],
            dependencies: [.package(product: "TroveFfiApple")],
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
            sources: ["Tests/**"],
            dependencies: [.target(name: "Trove"), .package(product: "TroveFfiApple")]
        ),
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
            dependencies: [.package(product: "TroveFfiApple")]
        ),
    ],
    schemes: smoke ? [
        .scheme(
            name: "TroveUISmoke",
            buildAction: .buildAction(targets: ["TroveSmoke", "TroveSmokeTests"]),
            testAction: .targets(["TroveSmokeTests"], configuration: .debug)
        ),
    ] : [
        .scheme(name: "TroveTV", buildAction: .buildAction(targets: ["TroveTV"])),
        .scheme(name: "Trove", buildAction: .buildAction(targets: ["Trove"])),
        .scheme(
            name: "TroveVideoContracts",
            buildAction: .buildAction(targets: ["Trove", "TroveVideoTests"]),
            testAction: .targets(["TroveVideoTests"], configuration: .debug)
        ),
    ]
)
