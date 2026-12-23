import type { Video } from "./api";
import { formatDate, formatSize } from "./format";

type Props = { videos: Video[]; selectedId: string };

export function Library({ videos, selectedId }: Props) {
  if (videos.length === 0) {
    return (
      <p className="message">
        The library is empty. Add a video with <code>reel put talk.mp4</code>.
      </p>
    );
  }
  return (
    <nav aria-label="Library">
      <ul>
        {videos.map((video) => (
          <li key={video.id}>
            <a href={`#${video.id}`} aria-current={video.id === selectedId}>
              <span>{video.title}</span>
              <small>
                {formatSize(video.size)} · {formatDate(video.created_at)}
              </small>
            </a>
          </li>
        ))}
      </ul>
    </nav>
  );
}
