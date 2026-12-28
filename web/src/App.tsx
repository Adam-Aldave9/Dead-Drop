import { type ComponentType, useEffect, useState } from "react";

import { NoVideo } from "./NoVideo";
import { Problem } from "./Problem";
import { StartPage } from "./StartPage";
import { VideoPage } from "./VideoPage";

const VIDEOS = "/f/";
const ID = /^[0-9a-f]{32}$/;

export function App() {
  const { pathname } = window.location;
  if (pathname === "/admin") return <Admin />;
  return (
    <>
      <header>
        <a href="/">Dead Drop</a>
      </header>
      <main>{page()}</main>
    </>
  );

  function page() {
    if (!pathname.startsWith(VIDEOS)) return <StartPage />;
    const id = pathname.slice(VIDEOS.length);
    return ID.test(id) ? <VideoPage id={id} /> : <NoVideo />;
  }
}

/** Loaded only when it is asked for, so the browser of a viewer never sees it. */
function Admin() {
  const [Page, setPage] = useState<ComponentType>();
  const [hasFailed, setHasFailed] = useState(false);

  useEffect(() => {
    import("./admin/AdminPage").then(
      ({ AdminPage }) => setPage(() => AdminPage),
      () => setHasFailed(true),
    );
  }, []);

  if (Page) return <Page />;
  return hasFailed ? (
    <Problem reason="The server cannot be reached." onRetry={() => window.location.reload()} />
  ) : (
    <p className="message">Loading…</p>
  );
}
