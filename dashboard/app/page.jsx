import {readFile} from "node:fs/promises";
import path from "node:path";

export const dynamic = "force-dynamic";
const tenants = ["atlas", "ocean"];
const mad = new Intl.NumberFormat("fr-MA", {style: "currency", currency: "MAD"});
const time = new Intl.DateTimeFormat("fr-MA", {dateStyle: "short", timeStyle: "short", timeZone: "UTC"});

function AccessGraph({vertices, edges}) {
  const coordinates = Object.fromEntries(["user", "role", "resource"].flatMap((type, column) =>
    vertices.filter(item => item.type === type).sort((a, b) => a.id.localeCompare(b.id))
      .map((item, row) => [item.id, [90 + column * 250, 72 + row * 40]])
  ));
  return <svg viewBox="0 0 680 300" role="img" aria-label="Utilisateurs, rôles et ressources du tenant">
    {["Utilisateurs", "Rôles", "Ressources"].map((label, i) =>
      <text key={label} x={90 + i * 250} y={26} textAnchor="middle">{label}</text>)}
    {edges.map(({src, dst}) => {
      const [x1, y1] = coordinates[src] ?? [];
      const [x2, y2] = coordinates[dst] ?? [];
      return x1 && x2 ? <line key={src + dst} x1={x1} y1={y1} x2={x2} y2={y2}/> : null;
    })}
    {Object.entries(coordinates).map(([id, [x, y]]) =>
      <g key={id}><title>{id}</title><circle cx={x} cy={y} r="13"/>
        <text className="node" x={x} y={y + 4} textAnchor="middle">{id.split(":").at(-1)}</text></g>)}
  </svg>;
}

export default async function Page({searchParams}) {
  const {tenant: selected, created} = await searchParams;
  const tenant = tenants.includes(selected) ? selected : tenants[0];
  let data;
  try {
    data = JSON.parse(await readFile(path.join(process.cwd(), "data", tenant + ".json"), "utf8"));
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }

  return <main>
    <header><h1>Activité des tenants</h1>
      <nav aria-label="Tenants">{tenants.map(name =>
        <a key={name} href={`?tenant=${name}`} aria-current={tenant === name ? "page" : undefined}>{name}</a>)}</nav>
    </header>
    <form action="/orders" method="post" className="panel">
      <input type="hidden" name="tenant" value={tenant}/>
      <label>Montant de la commande (MAD) <input name="amount" type="number" min="0.01" max="100000" step="0.01" required/></label>
      <button type="submit">Créer une commande</button>
      {created === "1" && <p role="status">Commande enregistrée.</p>}
    </form>
    {!data ? <p className="panel">Aucun export pour {tenant}. Exécutez le job Spark export.py après les analyses.</p> :
      <>
        <section className="panel">
          <h2>Commandes par ville · fenêtres de 10 min</h2>
          {data.kpi.length ? <div className="scroll"><table><thead><tr><th>Début UTC</th><th>Ville</th><th>Commandes</th><th>Chiffre d’affaires</th></tr></thead>
            <tbody>{data.kpi.map(row => <tr key={row.city + row.window.start}>
              <td>{time.format(new Date(row.window.start))}</td><td>{row.city}</td>
              <td>{row.orders}</td><td>{mad.format(row.ca_mad)}</td>
            </tr>)}</tbody></table></div> : <p>Aucune fenêtre finalisée.</p>}
        </section>
        <div className="grid">
          <section className="panel"><h2>Graphe des accès</h2><AccessGraph vertices={data.vertices} edges={data.edges}/></section>
          <section className="panel"><h2>Structures inhabituelles</h2>
            <ul>{data.alerts.map(item => <li key={item.id}>{item.id} · {item.reason} ({item.metric})</li>)}</ul>
            <h2>PageRank</h2><ol>{[...data.ranks].sort((a,b) => b.pagerank-a.pagerank).slice(0,5).map(item =>
              <li key={item.id}>{item.id} · {item.pagerank.toFixed(3)}</li>)}</ol>
          </section>
        </div>
      </>}
  </main>;
}
