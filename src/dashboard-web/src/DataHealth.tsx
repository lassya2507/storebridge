import { utcDayTime } from "./alerts";
import { describeFeed, feedName, problems, type Health } from "./health";

/** Whether the data is flowing: each feed's last 24 hours, then anything set aside, refused or given up. */
export function DataHealth({ health }: { health: Health | null }) {
  if (health === null) return <p className="status">Reading…</p>;
  const issues = problems(health);
  return (
    <div className="health">
      {health.feeds.length === 0 ? (
        <p className="status">Nothing has reached the cloud from this store in the last 24 hours.</p>
      ) : (
        <ul className="feeds">
          {health.feeds.map((f) => (
            <li key={f.connector}>
              <strong>{feedName(f.connector)}:</strong> {describeFeed(f)}
            </li>
          ))}
        </ul>
      )}
      {issues.length === 0 ? (
        <p>Nothing set aside, refused or given up.</p>
      ) : (
        <ul className="issues">
          {issues.map((line, i) => (
            <li key={i}>{line}</li>
          ))}
        </ul>
      )}
      <p className="legend">The last 24 hours of the cloud's clock, as of {utcDayTime(health.now)}.</p>
    </div>
  );
}
