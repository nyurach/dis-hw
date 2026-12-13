# dis-hw

Dataset split between a SQL database (**SQLite**) and a NoSQL database (**bbolt**).

[▶ YouTube video](https://youtu.be/j6GzrFlqmrY)

## Run

```bash
go run .
```

Open http://localhost:8080.

- On the first run, the app loads the CSV into `data/sales.sqlite` and `data/sales.bolt`.
- `go run . -init` wipes both databases and reloads them.

## Replication

**How the data is distributed.** The 18,000 transactions are split into three equal parts:

| Part | Stored in |
|---|---|
| 6000 | SQLite only |
| 6000 | bbolt only |
| 6000 | both databases |

Only the third part, the records stored in both databases, is replicated.

**Main database and copy.**
- **SQLite is the main database (primary).** Every change to a shared record is made here first: create, edit, delete, or the "Replicate to the other database" button.
- **bbolt holds the copy (replica).** Shared records in bbolt are never changed directly; they only receive changes from SQLite.
