import { formatAge, formatId, formatNumber } from "../format";
import type { WorkerJob, WorkerStatus, WorkerTask } from "./api";
import { HealthCell } from "./HealthCell";

type Props = { workers: WorkerStatus[]; areOutdated: boolean };

export function Workers({ workers, areOutdated }: Props) {
  if (workers.length === 0) {
    return <p>The leader has not heard from any worker.</p>;
  }
  return (
    <div className={areOutdated ? "table outdated" : "table"}>
      <table>
        <thead>
          <tr>
            <th>Worker</th>
            <th>State</th>
            <th className="number">Last heard</th>
            <th>Working on</th>
            <th>Tools</th>
          </tr>
        </thead>
        <tbody>
          {workers.map((worker) => (
            <tr key={worker.id}>
              <th scope="row" title={worker.id}>
                {formatId(worker.id)}
              </th>
              <HealthCell health={worker.health} />
              <td className="number" data-label="Last heard">
                {formatAge(worker.millis_ago)}
              </td>
              <td
                className={worker.health === "responding" ? "work" : "work outdated"}
                data-label="Working on"
              >
                <Jobs jobs={worker.jobs} />
              </td>
              <td data-label="Tools">{worker.tool}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Jobs({ jobs }: { jobs: WorkerJob[] }) {
  if (jobs.length === 0) {
    return "Nothing";
  }
  return (
    <ul className="jobs">
      {jobs.map(({ title, task }, index) => {
        const text = `${describe(task)}: ${title}`;
        return (
          <li key={index} title={text}>
            {text}
          </li>
        );
      })}
    </ul>
  );
}

function describe(task: WorkerTask) {
  switch (task.kind) {
    case "probe":
      return "Looking at the file";
    case "sound":
      return "Sound";
    case "part":
      return `Part ${formatNumber(task.number + 1)} of ${formatNumber(task.count)} in ${task.quality}p`;
  }
}
