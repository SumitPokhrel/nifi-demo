# Work-order data pipeline

The demo takes CSV files of synthetic equipment maintenance work orders and keeps orders that are HIGH or CRITICAL and whose status is OPEN or IN_PROGRESS. The same filtered records go to Kafka for live consumers and to MinIO for later use.

```text
C:\nifi-demo\input\work-orders-*.csv
  -> GetFile -> QueryRecord (CSV header -> SQL filter -> JSON array)
                    |-> PublishKafka -> work-orders (one JSON message per order)
                    |-> PutS3Object  -> work-orders-archive/YYYY-MM-DD/<filename>.json
                    `-> Quarantine  <- Kafka and S3 failures also go here
                                     C:\nifi-demo\failed\<FlowFile UUID>\
```

- **NiFi** ingests the files, converts and routes the records, and tracks where each FlowFile goes. The CSV header gives the schema its field names and the reader treats values as strings in this demo. Backpressure slows upstream processing when a queue reaches its limits. Provenance records the file's path through the flow, including its writes to Kafka and S3.
- **Kafka** buffers the filtered orders on one KRaft broker. A dashboard and any other consumer can read at their own pace using separate consumer groups. Consumers can replay retained messages by starting at an earlier offset.
- **MinIO** provides the S3 API locally. Each input file with matching orders produces one date-partitioned JSON object for archiving, audit, and batch jobs. Docker volumes persist the archive and Kafka data across restarts.

## Start and run

Start Docker Desktop and use a fresh WSL Ubuntu terminal with access to `docker version`. If the Windows NiFi UI is down, run `C:\nifi-2.13.0\bin\nifi.cmd start` from Windows PowerShell and wait for it to open on port 8443. Use your existing NiFi login.

```bash
cd ~/projects/nifi-demo
./demo.sh up
./demo.sh run
```

`up` starts Kafka and MinIO, creates the topic and bucket, creates a Python virtual environment, and builds and starts the NiFi flow through its REST API. The MinIO image builds from pinned upstream Community Edition source when it is missing locally. The first build can take a few minutes. MinIO credentials are generated in `.env` on first startup. View that file locally to sign into its console. The Compose ports bind to loopback.

`run` drops three files of 100 orders into the Windows input directory. It checks QueryRecord's provenance counts against the saved CSVs, consumes the committed Kafka messages using `kafka-console-consumer`, and reads the MinIO objects back to compare all records. It also checks processor states and bulletins. The command prints sample messages and archive keys, and saves a report beside the input copies in `runs/<run-id>/verification.json`. Run one batch at a time so the Kafka offset range belongs to that batch.

To generate a batch on its own, use `.venv/bin/python generate_data.py --files 3 --rows 100 --drop`. NiFi removes the Windows copies as it ingests them. `flow-definition.json` is the NiFi export. It includes the controller services and their parameter references. If you import it elsewhere, populate the MinIO secret in the parameter context and edit the paths and endpoints for that machine.

## Open and inspect

- **NiFi UI** at <https://localhost:8443/nifi>. Open **CSV to Kafka and S3**. A connection label shows its queue size. Right-click a connection and select **List queue** to see any FlowFiles waiting there. Fast runs often drain the queues before you can open them.
- **Provenance and lineage.** Right-click a processor and select **View data provenance**. Open an event to see attributes such as `filename` and `record.count`. Use **Show lineage** to follow the original CSV into the filtered child FlowFiles and see the Kafka and S3 sends.
- **Bulletins.** Check the processor's bulletin indicator or open **Bulletin Board** from NiFi's global menu. Failed input or output FlowFiles are quarantined under `C:\nifi-demo\failed` for inspection.
- **MinIO console** at <http://localhost:9001>. Browse `work-orders-archive`. Its S3 API is on `http://localhost:9000`. Kafka clients on Windows use `localhost:9092` and the `work-orders` topic.

## Stop

Run `./demo.sh stop` from `~/projects/nifi-demo` to stop the demo processors and containers. Docker keeps the topic and bucket data in named volumes. To shut down the Windows NiFi runtime as well, run `C:\nifi-2.13.0\bin\nifi.cmd stop` from Windows PowerShell.
