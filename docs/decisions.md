# My reading: keep or drop for Bronze
| Field | Share | Decision | Reason |
| :--- | :--- | :--- | :--- |
| `parsedcomment` | 18.3% | Drop | HTML rendering of comment; same information |
| `meta.uri`, `request_id`, `stream`, `topic` (part of) | 28.4% | Drop | Duplicate or plumbing |
| `title_url` | 6.5% | Drop | Rebuildable from domain + title |
| `notify_url` | 6.0% | Drop | Rebuildable from domain + revision IDs |
| `server_url`, `server_name` | 3.6% | Drop | Duplicates of domain |
| `schema` | 2.3% | Drop | Same constant string in every row |
| `comment` | 7.4% | Keep | Raw material for zero-shot classification later |
| `length.revision` | 2.9% | Keep | Edit size is a useful trend signal |
| `title`, `wiki`, `type`, `namespace`, `user`, `bot` | Small | Keep | Core analysis fields |
| `meta.offset`, `meta.partition` | Small | Maybe (Keep) | Lets you detect gaps and resume after a crash |