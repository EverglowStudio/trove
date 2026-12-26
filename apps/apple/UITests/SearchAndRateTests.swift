import XCTest

private typealias Record = [String: Any]

private struct Plan: Decodable {
    struct Step: Decodable {
        let step, launch: Int
        let action: String
    }
    let workspace_id, query, target, neighbor: String
    let stars: Int
    let titles: [String]
    let steps: [Step]
}

private struct Failure: Error, CustomStringConvertible {
    let description: String
    init(_ message: String) { description = message }
}

@MainActor
final class SearchAndRateTests: XCTestCase {
    private func attach(_ name: String, _ type: String, _ bytes: Data) {
        // The sandboxed runner cannot publish files in the host's private run directory.
        let item = XCTAttachment(data: bytes, uniformTypeIdentifier: type)
        item.name = name
        item.lifetime = .keepAlways
        add(item)
    }

    func testSearchAndRate() throws {
        guard let path = ProcessInfo.processInfo.environment["TROVE_SMOKE_DIR"] else { throw Failure("Missing directory") }
        let root = URL(fileURLWithPath: path)
        let plan = try JSONDecoder().decode(Plan.self, from: Data(contentsOf: root.appendingPathComponent("plan.json")))
        let fixture = try readRecord(root.appendingPathComponent("fixture.json"))
        guard let works = fixture["works"] as? [String: String] else { throw Failure("Invalid fixture") }
        let deadline = ContinuousClock.now.advanced(by: .seconds(60))
        var priorPID: Int?
        for number in 1...2 {
            let launch = SmokeLaunch(root: root, workspace: plan.workspace_id, launch: number)
            let driver = Driver(run: launch, plan: plan, works: works, deadline: deadline) { name, data in
                self.attach(name, "public.json", data)
            }
            guard driver.app.state == .notRunning else { throw Failure("Smoke app already running") }
            let home = root.appendingPathComponent("home").path
            driver.app.launchEnvironment = ["HOME": home, "CFFIXED_USER_HOME": home]
            driver.app.launchArguments = launch.arguments
            guard ContinuousClock.now < deadline else { throw Failure("Case timed out before launch \(number)") }
            driver.app.launch()
            do {
                try driver.start(previous: priorPID)
                priorPID = driver.pid
                try driver.exercise()
                try driver.quit()
                guard ContinuousClock.now < deadline else { throw Failure("Case timed out after quit \(number)") }
            } catch {
                attach("mac-failure.txt", "public.plain-text", Data(String(describing: error).utf8))
                if driver.app.state == .runningForeground {
                    attach("failure.png", "public.png", driver.app.screenshot().pngRepresentation)
                    if !driver.quitRequested { try? driver.quit() }
                }
                throw error
            }
        }
    }
}

private func readRecord(_ file: URL) throws -> Record {
    guard let value = try JSONSerialization.jsonObject(with: Data(contentsOf: file)) as? Record
    else { throw Failure("Invalid \(file.lastPathComponent)") }
    return value
}

@MainActor
private final class Driver {
    let app = XCUIApplication()
    let run: SmokeLaunch
    let plan: Plan
    let works: [String: String]
    let deadline: ContinuousClock.Instant
    private let publish: (String, Data) -> Void
    private(set) var quitRequested = false
    private(set) var pid = 0
    private var lastUI: [String] = []
    private var until: ContinuousClock.Instant = .now
    private var last: Record = [:]
    private var commandID: String?
    private var originalReason: String?

    init(run: SmokeLaunch, plan: Plan, works: [String: String], deadline: ContinuousClock.Instant,
         publish: @escaping (String, Data) -> Void) {
        self.publish = publish
        self.run = run
        self.plan = plan
        self.works = works
        self.deadline = deadline
    }

    private func begin() {
        lastUI = []
        until = min(.now.advanced(by: .seconds(10)), deadline)
    }

    private func wait<T>(_ message: String, _ check: () throws -> T?) throws -> T {
        while ContinuousClock.now < until {
            if FileManager.default.fileExists(atPath: run.file("error").path) {
                throw Failure("Observation failed: \(try readRecord(run.file("error")))")
            }
            if let result = try check() { return result }
            RunLoop.current.run(until: Date(timeIntervalSinceNow: 0.08))
        }
        throw Failure("Timed out waiting for \(message), last UI \(lastUI), last facts \(last)")
    }

    private func element(_ id: String) -> XCUIElement {
        app.descendants(matching: .any).matching(identifier: id).firstMatch
    }

    private func usable(_ item: XCUIElement) -> Bool {
        item.exists && item.isHittable && item.isEnabled
    }

    private func text(_ item: XCUIElement) -> String {
        // UIKit static text is exposed as the AX label. Catalyst returns an empty AX value.
        item.label.trimmingCharacters(in: .whitespacesAndNewlines)
    }

    private func read(_ name: String) throws -> Record? {
        guard FileManager.default.fileExists(atPath: run.file(name).path) else { return nil }
        let data = try readRecord(run.file(name))
        guard data["pid"] as? Int == pid else { throw Failure("Mismatched \(name) process") }
        return data
    }

    private func readFacts() throws -> Record? {
        guard let value = try read("facts")?["rust"] as? Record else { return nil }
        last = value
        if let commands = value["commands"] as? [Record],
           commands.count > 1 || commands.contains(where: { $0["status"] as? String == "failed" }) {
            throw Failure("Unexpected commands: \(commands)")
        }
        if let command = (value["commands"] as? [Record])?.first {
            guard let id = command["id"] as? String, !id.isEmpty,
                  commandID == nil || commandID == id else { throw Failure("Rating command changed") }
            commandID = id
        }
        return value
    }

    private func facts(_ query: String? = nil) throws -> Record? {
        guard let value = try readFacts(), value["ready"] as? Bool == true else { return nil }
        if let query, value["query"] as? String != query { return nil }
        return value
    }

    private func save(_ action: String, _ evidence: Record) throws {
        guard let step = plan.steps.first(where: { $0.launch == run.launch && $0.action == action })
        else { throw Failure("Missing \(action) step") }
        var result = evidence
        result["step"] = step.step
        result["action"] = action
        result["launch"] = run.launch
        result["pid"] = pid
        publish("step-\(step.step).json", try JSONSerialization.data(withJSONObject: result))
    }

    func start(previous: Int?) throws {
        begin()
        pid = try wait("new process") {
            guard FileManager.default.fileExists(atPath: run.file("started").path),
                  let id = try readRecord(run.file("started"))["pid"] as? Int, id > 0, id != previous
            else { return nil }
            return id
        }
        let exit = element("trove.view.search-exit")
        let toggle = element("trove.view.search-button")
        let _: Record = try wait("workspace") {
            guard let state = try facts(), usable(exit) || usable(toggle) else { return nil }
            return state
        }
        if usable(exit) { exit.click() }
        let button: XCUIElement = try wait("collapsed search") {
            try facts("") != nil && usable(toggle) ? toggle : nil
        }
        button.click()
        let field = element("trove.view.search-input")
        let initial: Record = try wait("editable search") {
            guard usable(field), app.alerts.count == 0 else { return nil }
            return try facts("")
        }
        if run.launch == 1 {
            guard let rows = initial["rows"] as? [Record],
                  Set(rows.compactMap { $0["work_id"] as? String }).count == rows.count,
                  rows.allSatisfy({ row in
                      guard let title = row["title"] as? String, let work = works[title] else { return false }
                      return row["work_id"] as? String == work && row["rating100"] is NSNull
                  }), (initial["commands"] as? [Record])?.isEmpty == true
            else { throw Failure("Unexpected initial library") }
            try save("open", ["rust": initial, "ui": ["opened": usable(field)]])
        }
    }

    private var rows: [XCUIElement] {
        app.descendants(matching: .any).matching(identifier: "trove.smoke.row-title")
            .allElementsBoundByIndex.filter { $0.isHittable }
    }

    private func matches(_ state: Record, rated: Bool) -> Bool {
        guard let hits = state["rows"] as? [Record], hits.count == plan.titles.count,
              hits.compactMap({ $0["title"] as? String }).sorted() == plan.titles.sorted() else { return false }
        return hits.allSatisfy { row in
            guard let title = row["title"] as? String, let id = works[title],
                  row["work_id"] as? String == id else { return false }
            if rated && title == plan.target { return row["rating100"] as? Int == plan.stars * 20 }
            return row["rating100"] is NSNull
        }
    }

    private var star: XCUIElement { element("trove.inspector.star.\(plan.stars)") }

    private func select(_ name: String) throws {
        let row: XCUIElement = try wait("row \(name)") { rows.first { text($0) == name } }
        row.click()
        let toggle = element("trove.view.inspector-toggle")
        if toggle.exists && toggle.value as? String == "Hidden" { toggle.click() }
    }

    private func detail(_ name: String, rated: Bool, after id: String? = nil) throws -> (Record, Record) {
        let title = element("trove.inspector.title")
        let rating = element("trove.inspector.rating-value")
        var reconciled = false
        return try wait("detail \(name)") {
            guard let state = try readFacts(), let commands = state["commands"] as? [Record] else { return nil }
            if let id {
                guard let command = commands.first else { return nil }
                guard let original = commandID, command["id"] as? String == original,
                      command["work_id"] as? String == id else { throw Failure("Rating command changed") }
                if command["status"] as? String == "unknown_awaiting_reconcile" {
                    originalReason = originalReason ?? command["reason"] as? String
                    let button = element("trove.smoke.reconcile.\(original)")
                    if !reconciled && usable(button) && ContinuousClock.now < until {
                        reconciled = true
                        button.click()
                    }
                    return nil
                }
                guard command["confirmed"] as? Bool == true,
                      command["status"] as? String == "succeeded",
                      command["rating100"] as? Int == plan.stars * 20 else { return nil }
            } else if !commands.isEmpty { throw Failure("Unexpected rating command") }
            guard state["ready"] as? Bool == true, state["query"] as? String == plan.query,
                  matches(state, rated: rated), let work = works[name],
                  state["selected"] as? String == work, state["inspected"] as? String == work,
                  title.exists, rating.exists, title.isHittable, rating.isHittable, usable(star) else { return nil }
            let shown = text(title)
            let value = text(rating)
            lastUI = [shown, value]
            guard shown == name else { return nil }
            var ui: Record = ["title": shown]
            if rated && name == plan.target {
                guard let stars = Int(value.prefix(while: { $0.isNumber })), stars == plan.stars,
                      value == "\(stars) ★ (\(stars * 20)/100)" else { return nil }
                ui["stars"] = stars
            } else {
                guard value == "Unrated" else { return nil }
                ui["stars"] = NSNull()
            }
            return (state, ui)
        }
    }

    func exercise() throws {
        // Reopening checks search, the target and its neighbor independently under the same case deadline.
        begin()
        let input = element("trove.view.search-input")
        input.click()
        input.typeText(plan.query)
        let (search, titles): (Record, [String]) = try wait("search results") {
            guard let state = try facts(plan.query), matches(state, rated: run.launch == 2) else { return nil }
            guard (state["commands"] as? [Record])?.isEmpty == true else {
                throw Failure("Unexpected command before selection")
            }
            let visible = rows.map { text($0) }
            lastUI = visible
            return visible.sorted() == plan.titles.sorted() ? (state, visible) : nil
        }
        if run.launch == 1 {
            try save("search", ["rust": search, "ui": ["titles": titles]])
            begin()
            try select(plan.target)
            let (before, initial) = try detail(plan.target, rated: false)
            var ui = initial
            ui["enabled"] = star.isEnabled
            try save("select", ["rust": before, "ui": ui])
            begin()
            star.click()
            do {
                let (after, updated) = try detail(plan.target, rated: true, after: works[plan.target])
                try save("rate", ["rust": after, "ui": updated])
            } catch {
                guard let originalReason, let commandID else { throw error }
                throw Failure("Rating \(commandID) initially unknown: \(originalReason). \(error)")
            }
        } else {
            begin()
            try select(plan.target)
            let (state, restored) = try detail(plan.target, rated: true)
            var ui = restored
            begin()
            try select(plan.neighbor)
            let (_, adjacent) = try detail(plan.neighbor, rated: true)
            ui["titles"] = titles
            ui["neighbor_title"] = adjacent["title"]
            ui["neighbor_stars"] = adjacent["stars"]
            try save("reopen", ["rust": state, "ui": ui])
        }
    }

    func quit() throws {
        guard app.state == .runningForeground else { throw Failure("Smoke app lost foreground before quit") }
        quitRequested = true
        app.typeKey("q", modifierFlags: .command)
        // Give shutdown its full budget to capture drain evidence even after a case timeout.
        let exited = app.wait(for: .notRunning, timeout: 10)
        let ui = try read("quit")?["ui_clean"] as? Bool == true
        let library = try read("library")
        let clean = library?["library_clean"] as? Bool == true
        let ack = library?["ack"] as? Bool == true
        try save("quit", ["close": ["ui_clean": ui, "library_clean": clean, "ack": ack, "exited": exited]])
        guard ui, clean, ack, exited else { throw Failure("Incomplete cooperative quit \(run.launch)") }
    }
}
