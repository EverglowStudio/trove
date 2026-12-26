export async function catalog({title, cursor}, {http}) {
    const page = await http.getJson("/catalog", {query: {q: title, page: cursor ?? ""}})
    const items = page.items.map(r => ({key: String(r.id), title: r.name, work: r.work}))
    return {items, cursor: page.next ?? null}
}

export function resolveStream({key}) {
    return {url: "/" + encodeURIComponent(key) + ".mp4"}
}
