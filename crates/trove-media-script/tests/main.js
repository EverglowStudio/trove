export async function lookupMetadata(query, ctx) {
    const data = await ctx.http.getJson("https://api.example.com/search", {query: {code: query.key.code}});
    return data.results.filter(row => row.code === query.key.code)
        .slice(0, query.max_candidates)
        .map(row => ({id: String(row.id), title: row.name, sourceUrl: row.page}));
}

export async function search(query, ctx) {
    const page = await ctx.http.postJson(ctx.config.endpoint, {
        body: {query: "items", variables: {cursor: query.cursor}}
    });
    return {items: page.items.map(item => item.trim()), next: page.next};
}
