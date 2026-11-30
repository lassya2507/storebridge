import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { httpApi } from "./api";
import { App } from "./App";
import { connectHub } from "./live";
import "./styles.css";

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App api={httpApi} connect={connectHub} />
  </StrictMode>,
);
