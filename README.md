# WB FBS Stock Sync

Synchronize seller-fulfilled Wildberries inventory from a warehouse CSV. The service matches barcodes to product sizes, updates the selected FBS warehouses, and verifies writes through the WB API. Its fulfillment workflow also groups eligible assembly orders into supplies and attaches Chestny ZNAK marking codes.

## What it does

- **Stock synchronization.** Preview changes, run a single pass, or run the single-warehouse poller with a local status page. SQLite preserves the last confirmed warehouse quantities so a repeated export does not refill a unit sold on WB.
- **Warehouse routing.** A multi-warehouse CSV uses a configured name-to-ID mapping. The same size can have different quantities at different warehouses. Missing or invalid rows are reported; unambiguous negative or conflicting quantities publish a protective zero.
- **FBS fulfillment.** Find orders for configured marked articles, match an unused code to the exact variant, assemble compatible orders into supplies, and read back attached codes. A shortage blocks only the affected order. The service leaves supplies open for review and dispatch.
- **Restart and recovery.** Record write intentions before sending them. If a write may have reached WB, retain the journal and reconcile before another attempt. A separate, optional outage policy can publish quantity one for a previously approved stock scope.

## Requirements

- Python 3.13 or later. The service uses the standard library.
- A WB API token with access to **Content** and **Marketplace** for the relevant seller. Set `WB_API_TOKEN` in the process environment or pass a private file with `--token-file`. API origins default to official WB production. To use the official sandbox, set both `--content-url` and `--marketplace-url` to their matching sandbox origins.
- One active SQLite state file per seller and API environment. Keep the files containing tokens, inventory, marking codes and approval values outside version control.

## Stock preview and polling

Use a UTF-8 file with the header `баркод;остаток`. Each quantity is the available number of selling units for the exact barcode. Publish via an atomic rename in the exchange directory. The following command previews one FBS warehouse. Replace `12345` and the paths with your values.

```sh
python -m wb_fbs_sync once --csv ./data/stocks.csv --state ./data/wb.sqlite --warehouse 12345
```

With verified configuration, add `--allow-writes` to enable writes on an official WB origin. Use `serve` in place of `once` to poll every minute. The single-warehouse status page listens on `127.0.0.1:8080` by default. A partial pass returns exit code 1 and lists the affected rows or targets in JSON.

## Multi-warehouse fulfillment

Use a UTF-8 CSV with the header `баркод;склад;остаток` and set each warehouse name exactly as it appears in the file. Keep each GS1 marking code on its own line, retaining its original separators. The following example uses illustrative IDs and an illustrative article.

```json
{
  "run_id": "batch-001",
  "warehouses": {"Primary": 12345, "Secondary": 67890},
  "marked_articles": ["ARTICLE-001"]
}
```

Preview the publication and order scope:

```sh
python -m wb_fbs_sync fulfillment-preview --csv ./data/stocks.csv --state ./data/wb.sqlite --fulfillment-config ./data/fulfillment.json --marking-codes ./data/marking.txt
```

For an active run, replace `fulfillment-preview` with `fulfillment-run` and add `--approval-file ./data/approval.txt --allow-writes`. Inspect the new process's preview, then put the displayed `approval` value into that local file. Start with an absent or empty approval file. The process checks that the inputs still match the preview before releasing writes. It prints JSON with warehouse and per-order results. An optional `trigger_warehouse` names a configured warehouse whose first stock write requires a real change.

Fulfillment uses one fixed stock publication and marking file for the lifetime of the run. To begin a different batch, stop the previous process safely and preview the new files with a distinct `run_id` against the same SQLite database for that seller and environment.

## Recovery and validation

Single-warehouse commands `fallback-preview`, `fallback-confirm`, and `recover` manage the approved outage scope and uncertain stock writes. Use `python -m wb_fbs_sync --help` for arguments. The fallback can make unavailable stock sellable. Enable it only for an explicitly reviewed warehouse policy. Readback failures in fulfillment preserve local intentions and stop the affected write until it can be reconciled.

```sh
python -B -m unittest discover -s tests -v
```

The test suite exercises the CLI and a local WB simulator, including multi-warehouse routing, missing codes, retries, and ambiguous writes. Production operations and availability of specific methods for an individual seller still require validation with the intended account. [WB inventory API](https://dev.wildberries.ru/en/docs/openapi/item-management) · [WB FBS orders and supplies API](https://dev.wildberries.ru/en/docs/openapi/orders-fbs)
