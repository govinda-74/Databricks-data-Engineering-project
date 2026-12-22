# Privacy and access rules (GDPR / DSGVO)

> **All customer data here is fake.** The people were invented with the Faker library and their
> emails use `example.com`, which is reserved for examples. The energy prices and weather are real.

This part shows how a German energy company could handle personal data: hide it, limit who sees it,
and keep a correct history of changes.

```mermaid
flowchart LR
    A[bronze.customers_raw<br/>names and emails] --> B[silver.customers<br/>email replaced by a hash] --> C[gold.dim_customer<br/>history, mask, row filter]
    M[bronze.meter_readings_raw<br/>one row per hour] --> D[gold.fact_consumption_daily<br/>row filter]
    C --> D
```

The same flow as recorded by Unity Catalog (lineage graph, owner names removed):

![Lineage graph: silver customers feeds dim_customer, which feeds fact_consumption_daily](images/lineage.png)

## 1. Hiding emails: salted SHA-256

A hash turns an email into 64 letters and digits that cannot be turned back. The same email always gives
the same hash, so tables can still be joined on it.

A plain hash is weak, because someone could hash a list of known emails and compare. So a secret random
text, the **salt**, is added first. It is stored in Databricks secrets (scope `energy-gdpr`, key
`email_salt`) and is not in this repository. If the salt is replaced, every hash changes.

This is *pseudonymisation*, not anonymisation: whoever has the salt can check a known email against the
hashes. Under GDPR, pseudonymised data still counts as personal data (recital 26).

## 2. Limiting who sees what

| Group | What it adds |
|---|---|
| `analysts` | May read the gold tables. No access to bronze and silver |
| `energy_pii_readers` | Real names and full postal codes. Everyone else sees `*** hidden ***` and `80xxx` |
| `energy_all_regions` | Customers of every region |
| `energy_region_south` | Customers in the south only. The same pattern works for `north`, `east` and `west` |

- **Column mask** (`resources/masks.sql`): changes what is shown, not what is stored.
- **Row filter** (`resources/masks.sql`): removes rows of other regions. Someone in no region group sees no customers.
- **Grants** (`resources/grants.sql`): no grant means no access.

The rules are part of the tables, so they apply in every tool and to the owner too.

## 3. Keeping history: SCD Type 2

`dim_customer` has one row per *version* of a customer. When someone changes tariff, the old row gets a
`valid_to` date and a new row starts. A simple overwrite would make October's use look as if it had
happened on December's tariff.

`fact_consumption_daily` links each day to the version that was valid on that day.

## Results (22 December 2026)

310 customers have 372 versions: 62 changes of tariff or address were kept. Running the build a second time
added nothing. The 22 automatic tests pass (7 are for this part), and none of the
energy tables or the daily job were changed.

The rules were tested by changing the owner's own groups and running the same queries:

| Groups | Customer versions seen | Name | Postal code |
|---|---|---|---|
| Both full-access groups | 372, all regions | real | full |
| `energy_region_south` only | 101, south only | `*** hidden ***` | `79xxx` |
| None | 0 | - | - |

**Not tested:** that a member of `analysts` is refused on bronze and silver. That needs a second user, because
the owner can always open their own tables. The list of grants shows gold only.

## Things to watch

- **The build must run with full access.** The MERGE reads the masked table. Without the two groups it would
  compare real names with `*** hidden ***`, see changes everywhere and write a false history. The notebook
  checks this first and stops.
- **Do not add customer tables to the published dashboard.** It shows data through the owner's access, so
  every visitor would see what the owner sees, including real names.
- **Deleting a person** (GDPR article 17) is not built. It would mean deleting them from bronze, silver and gold,
  and then running `VACUUM`, because Delta keeps old file versions for a while.
- **Customers who leave** are not handled: a customer missing from a snapshot keeps their last version.

## How to run it

It is not part of the daily job, because the fake data does not change. From PowerShell in `D:\databricks\energy-pipeline`:

```
python submit_job.py src/gdpr/gdpr_job.json
```

Running it again changes nothing in the history. The files must first be in
`/Workspace/Users/<you>/energy-pipeline/` (`src/gdpr/`, `resources/`).

For a new workspace, first create the four groups, add yourself to `energy_pii_readers` and
`energy_all_regions`, and store a random salt as the secret `email_salt` in the scope `energy-gdpr`.
A new group membership can take several minutes to work.
