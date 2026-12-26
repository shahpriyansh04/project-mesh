import { api } from "../api.ts";
import { useResource } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { CopyButton } from "../ui/CopyButton.tsx";
import { Failure, Loading } from "../ui/States.tsx";

export function ConfigView() {
  const { status } = useMesh();
  const { data, error, reload } = useResource(api.config);
  return (
    <>
      <div className="title">
        <h1>Config file</h1>
        {data !== null && <CopyButton text={data} label="Copy the config file" />}
      </div>
      <p className="hint">
        The YAML file of {status.name}, with secrets masked. Changes to services and rules in the dashboard are saved here;
        everything else is edited in the file and read at the next start.
      </p>
      <Failure error={error} onRetry={() => void reload()} />
      {data === null && !error && <Loading what="the config file" />}
      {data !== null && (
        <pre className="file" tabIndex={0} aria-label="Config file">
          {data}
        </pre>
      )}
    </>
  );
}
