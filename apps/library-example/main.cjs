const { app, BrowserWindow } = require("electron");
const { join } = require("node:path");

const directory = process.argv[2];
app.setPath("userData", directory);
app.commandLine.appendSwitch("disable-background-networking");
app.whenReady().then(async () => {
  const window = new BrowserWindow({
    width: 640, height: 500,
    webPreferences: {
      contextIsolation: true, nodeIntegration: false, sandbox: false,
      preload: join(__dirname, "../../target/bindings/library-electron/src/ffi/electron/preload.cjs"),
    },
  });
  window.webContents.setWindowOpenHandler(() => ({ action: "deny" }));
  window.webContents.on("will-navigate", event => event.preventDefault());
  await window.loadFile(join(__dirname, "index.html"));
  const root = JSON.stringify(join(directory, "library"));
  const result = await window.webContents.executeJavaScript(`import("./electron.mjs").then(m => m.run(${root}))`);
  console.log(JSON.stringify({ electron: process.versions.electron, platform: process.platform, ...result }));
  app.quit();
}).catch(error => {
  console.error("Library example failed", error.variant ?? error.message);
  app.exit(1);
});
