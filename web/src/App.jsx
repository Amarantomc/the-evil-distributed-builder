import { Link, NavLink, Route, Routes } from "react-router-dom";
import RunsPage from "./pages/RunsPage.jsx";
import RunPage from "./pages/RunPage.jsx";
import NewRunPage from "./pages/NewRunPage.jsx";

export default function App() {
  return (
    <>
      <header className="topbar">
        <Link to="/" className="brand"><span className="logo" aria-hidden="true" />Evil Builder</Link>
        <nav aria-label="Main">
          <NavLink to="/" end>Runs</NavLink>
        </nav>
        <Link to="/new" className="btn primary">New run</Link>
      </header>
      <main>
        <Routes>
          <Route path="/" element={<RunsPage />} />
          <Route path="/new" element={<NewRunPage />} />
          <Route path="/runs/:id" element={<RunPage />} />
          <Route path="*" element={<p className="empty">Page not found. <Link to="/">Back to runs</Link></p>} />
        </Routes>
      </main>
    </>
  );
}
