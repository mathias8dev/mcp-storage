import { createRoot } from "react-dom/client";
import { connect } from "./connection";
import { errorMessage } from "./details";
import { Explorer } from "./explorer";
import { createStorageClient } from "./storage";
import "./style.css";

const app = createRoot(document.getElementById("root")!);
app.render(<main className="initial" role="status">Connecting to file storage…</main>);
function showError(error: unknown) {
  app.render(<main className="initial">
    <h1>File Manager</h1>
    <p className="error" role="alert">{errorMessage(error)}</p>
  </main>);
}
void connect(connection => {
  app.render(<Explorer client={createStorageClient(connection)} />);
}, showError).catch(showError);
