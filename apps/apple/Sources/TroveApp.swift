import SwiftUI

@main
@MainActor
struct TroveApp: App {
    @StateObject private var model = MediaModel()
    @Environment(\.scenePhase) private var scenePhase

    var body: some Scene {
        WindowGroup {
            MediaView(model: model)
                .task { model.setActive(scenePhase == .active) }
                .onChange(of: scenePhase) { phase in
                    if phase == .active { model.setActive(true) }
                    if phase == .background { model.setActive(false) }
                }
        }
        #if targetEnvironment(macCatalyst)
        .commands {
            CommandGroup(replacing: .appTermination) {
                Button("Quit Trove") { model.quit() }
                    .keyboardShortcut("q", modifiers: .command)
                    .disabled(model.quitting)
            }
        }
        #endif
    }
}
