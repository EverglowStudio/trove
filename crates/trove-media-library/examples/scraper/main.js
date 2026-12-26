export async function lookupMetadata({key, max_candidates}, {http}) {
    const result = await http.getJson("/search", {query: {q: key.hints.title}})
    return result.items.slice(0, max_candidates).map(row => ({
        id: String(row.id), title: row.name, summary: row.description
    }))
}
