"""Build, start, stop, and export the Windows NiFi work-order demo."""

import argparse
import json
import time
from pathlib import Path

from nifi_api import NIFI_URL, NiFi

GROUP_NAME = "CSV to Kafka and S3"
GROUP_COMMENT = "Local work-order demo managed by ~/nifi-demo/build_flow.py"
CONTEXT_NAME = "Local work-order demo"
FILTER_SQL = 'SELECT * FROM FLOWFILE WHERE "status" <> \'CLOSED\' AND "priority" IN (\'HIGH\', \'CRITICAL\')'
SERVICES = {
    "Work order CSV reader": "CSVReader",
    "Archive JSON array writer": "JsonRecordSetWriter",
    "Kafka JSON reader": "JsonTreeReader",
    "Kafka single-record JSON writer": "JsonRecordSetWriter",
    "Local Kafka connection": "Kafka3ConnectionService",
    "Local MinIO credentials": "AWSCredentialsProviderControllerService",
}
PROCESSORS = {
    "Ingest work order CSVs": ("GetFile", (0, 0)),
    "Keep active high-priority orders": ("QueryRecord", (330, 0)),
    "Publish one Kafka message per order": ("PublishKafka", (680, -140)),
    "Archive JSON batch in MinIO": ("PutS3Object", (680, 140)),
    "Quarantine failed FlowFiles": ("PutFile", (1050, 310)),
}
CONNECTIONS = (
    ("Input CSV", "Ingest work order CSVs", "success", "Keep active high-priority orders"),
    ("Filtered JSON to Kafka", "Keep active high-priority orders", "matched", "Publish one Kafka message per order"),
    ("Filtered JSON to archive", "Keep active high-priority orders", "matched", "Archive JSON batch in MinIO"),
    ("Filter failures", "Keep active high-priority orders", "failure", "Quarantine failed FlowFiles"),
    ("Kafka failures", "Publish one Kafka message per order", "failure", "Quarantine failed FlowFiles"),
    ("Archive failures", "Archive JSON batch in MinIO", "failure", "Quarantine failed FlowFiles"),
)


class DemoFlow:
    def __init__(self, api):
        self.api = api
        self.request = api.request
        root = self.request("GET", "/flow/process-groups/root")["processGroupFlow"]
        self.root_id = root["id"]
        self.root_flow = root["flow"]
        self.group = None
        for group in self.root_flow["processGroups"]:
            if group["component"]["name"] == GROUP_NAME:
                if group["component"].get("comments") != GROUP_COMMENT:
                    raise RuntimeError(f"A different process group already uses the name {GROUP_NAME}.")
                self.group = group

    @property
    def group_id(self):
        if self.group is None:
            raise RuntimeError("The demo process group has not been created.")
        return self.group["id"]

    @property
    def group_path(self):
        return f"/process-groups/{self.group_id}"

    def ensure_group(self):
        if self.group is None:
            positions = [
                entry["position"]["y"] for entries in self.root_flow.values()
                if isinstance(entries, list) for entry in entries if isinstance(entry.get("position"), dict)
            ]
            self.group = self.request("POST", f"/process-groups/{self.root_id}/process-groups", {
                "revision": self.api.revision(),
                "component": {
                    "name": GROUP_NAME, "comments": GROUP_COMMENT,
                    "position": {"x": 100, "y": max(positions, default=-260) + 360},
                },
            })
        return self.group

    def services(self):
        response = self.request("GET", f"/flow{self.group_path}/controller-services")
        return {item["component"]["name"]: item for item in response["controllerServices"]
                if item["component"]["parentGroupId"] == self.group_id}

    def processors(self):
        response = self.request("GET", f"{self.group_path}/processors")
        return {item["component"]["name"]: item for item in response["processors"]}

    def ensure_components(self):
        service_types = self.request("GET", "/flow/controller-service-types")["controllerServiceTypes"]
        processor_types = self.request("GET", "/flow/processor-types")["processorTypes"]
        services = self.services()
        processors = self.processors()
        for name, kind in SERVICES.items():
            self.ensure_component(services, service_types, "controller-services", name, kind)
        for name, (kind, (x, y)) in PROCESSORS.items():
            self.ensure_component(processors, processor_types, "processors", name, kind, {"x": x, "y": y})
        return services, processors

    def ensure_component(self, entities, catalog, path, name, kind, position=None):
        matches = [item for item in catalog if item["type"].rsplit(".", 1)[-1] == kind
                   and item["bundle"]["version"] == "2.13.0"]
        if len(matches) != 1:
            raise RuntimeError(f"Expected one NiFi 2.13.0 component type for {kind}, found {len(matches)}.")
        selected = matches[0]
        if name in entities:
            if entities[name]["component"]["type"] != selected["type"]:
                raise RuntimeError(f"Unexpected component type for {name}.")
            return
        component = {"name": name, "type": selected["type"], "bundle": selected["bundle"]}
        if position:
            component["position"] = position
        entities[name] = self.request("POST", f"{self.group_path}/{path}", {
            "revision": self.api.revision(), "component": component,
        })

    def ensure_context(self, credentials, service):
        group = self.request("GET", self.group_path)
        contexts = self.request("GET", "/flow/parameter-contexts")["parameterContexts"]
        context = next((item for item in contexts if item["component"]["name"] == CONTEXT_NAME), None)
        if context is None:
            parameters = []
            descriptors = service["component"]["descriptors"]
            for name, key, variable in (
                ("MinIO access key", "Access Key ID", "MINIO_ROOT_USER"),
                ("MinIO secret key", "Secret Access Key", "MINIO_ROOT_PASSWORD"),
            ):
                parameters.append({"parameter": {
                    "name": name, "sensitive": descriptors[key]["sensitive"], "value": credentials[variable],
                }})
            context = self.request("POST", "/parameter-contexts", {
                "revision": self.api.revision(),
                "component": {"name": CONTEXT_NAME, "description": GROUP_COMMENT, "parameters": parameters},
            })
        elif context["component"].get("description") != GROUP_COMMENT:
            raise RuntimeError(f"A different parameter context already uses the name {CONTEXT_NAME}.")

        if (group["component"].get("parameterContext") or {}).get("id") != context["id"]:
            self.request("PUT", self.group_path, {
                "revision": group["revision"],
                "component": {"id": self.group_id, "parameterContext": {"id": context["id"]}},
            })

    def configure(self, entity, path, properties, terminate=(), dynamic=()):
        component = entity["component"]
        config = component["config"] if path == "processors" else component
        descriptors = config["descriptors"]
        for key, value in properties.items():
            if key in dynamic:
                continue
            if key not in descriptors:
                raise RuntimeError(f"{component['name']} does not advertise the property {key!r}.")
            options = descriptors[key].get("allowableValues") or []
            allowed = [option.get("allowableValue", option)["value"] for option in options]
            if allowed and value not in allowed:
                raise RuntimeError(f"{component['name']} rejected {key!r}={value!r}. API options: {allowed}")

        update = {"properties": properties}
        if path == "processors":
            known = {relationship["name"] for relationship in component["relationships"]}
            if not set(terminate) <= known:
                raise RuntimeError(f"{component['name']} does not advertise all relationships in {terminate}.")
            update["autoTerminatedRelationships"] = list(terminate)
        current = config.get("properties", {})
        matching_properties = all(
            current.get(key) == value or (descriptors.get(key, {}).get("sensitive") and current.get(key) == "********")
            for key, value in properties.items()
        )
        matching_termination = set(config.get("autoTerminatedRelationships") or ()) == set(terminate)
        if matching_properties and matching_termination:
            return entity
        component_id = component["id"]
        update = {"config": update} if path == "processors" else update
        return self.request("PUT", f"/{path}/{component_id}", {
            "revision": entity["revision"], "component": {"id": component_id, **update},
        })

    def configure_services(self, services):
        configs = {
            "Work order CSV reader": {
                "Schema Access Strategy": "csv-header-derived", "CSV Format": "rfc-4180",
                "Treat First Line as Header": "true",
            },
            "Archive JSON array writer": {"Output Grouping": "output-array"},
            "Kafka JSON reader": {"Schema Access Strategy": "infer-schema"},
            "Kafka single-record JSON writer": {"Output Grouping": "output-oneline"},
            "Local Kafka connection": {"bootstrap.servers": "localhost:9092", "security.protocol": "PLAINTEXT"},
            "Local MinIO credentials": {
                "Use Default Credentials": "false",
                "Use Anonymous Credentials": "false",
                "Access Key ID": "#{MinIO access key}",
                "Secret Access Key": "#{MinIO secret key}",
            },
        }
        for name, properties in configs.items():
            self.configure(services[name], "controller-services", properties)

    def configure_processors(self, processors, services):
        service_ids = {name: entity["id"] for name, entity in services.items()}
        configs = {
            "Ingest work order CSVs": ({
                "Input Directory": "C:/nifi-demo/input",
                "File Filter": r"^work-orders-.*\.csv$",
                "Keep Source File": "false", "Recurse Subdirectories": "false", "Polling Interval": "1 sec",
            }, (), ()),
            "Keep active high-priority orders": ({
                "Record Reader": service_ids["Work order CSV reader"],
                "Record Writer": service_ids["Archive JSON array writer"],
                "Include Zero Record FlowFiles": "false", "matched": FILTER_SQL,
            }, ("original",), ("matched",)),
            "Publish one Kafka message per order": ({
                "Kafka Connection Service": service_ids["Local Kafka connection"],
                "Topic Name": "work-orders", "Publish Strategy": "USE_VALUE", "acks": "all",
                "Record Reader": service_ids["Kafka JSON reader"],
                "Record Writer": service_ids["Kafka single-record JSON writer"],
                "Record Metadata Strategy": "FROM_PROPERTIES",
            }, ("success",), ()),
            "Archive JSON batch in MinIO": ({
                "AWS Credentials Provider Service": service_ids["Local MinIO credentials"],
                "Bucket": "work-orders-archive", "Region": "us-east-1",
                "Object Key": "${now():format('yyyy-MM-dd', 'UTC')}/${filename:substringBeforeLast('.'):append('.json')}",
                "Content Type": "application/json", "Endpoint Override URL": "http://localhost:9000",
                "Use Path Style Access": "true", "Use Chunked Encoding": "false",
            }, ("success",), ()),
            "Quarantine failed FlowFiles": ({
                "Directory": "C:/nifi-demo/failed/${uuid}",
                "Create Missing Directories": "true", "Conflict Resolution Strategy": "fail",
            }, ("success", "failure"), ()),
        }
        return {
            name: self.configure(processors[name], "processors", properties, terminate, dynamic)
            for name, (properties, terminate, dynamic) in configs.items()
        }

    def ensure_connections(self, processors):
        path = f"{self.group_path}/connections"
        existing = {item["component"]["name"]: item["component"] for item in self.request("GET", path)["connections"]}
        for name, source, relationship, destination in CONNECTIONS:
            source_entity = processors[source]
            if relationship not in {item["name"] for item in source_entity["component"]["relationships"]}:
                raise RuntimeError(f"{source} does not advertise relationship {relationship}.")
            source_id, destination_id = source_entity["id"], processors[destination]["id"]
            if name in existing:
                connection = existing[name]
                if (connection["source"]["id"], connection["destination"]["id"], connection["selectedRelationships"]) != (
                    source_id, destination_id, [relationship],
                ):
                    raise RuntimeError(f"The existing connection {name} has unexpected endpoints.")
                continue
            self.request("POST", path, {
                "revision": self.api.revision(),
                "component": {
                    "name": name,
                    "source": {"id": source_id, "groupId": self.group_id, "type": "PROCESSOR"},
                    "destination": {"id": destination_id, "groupId": self.group_id, "type": "PROCESSOR"},
                    "selectedRelationships": [relationship],
                    "backPressureObjectThreshold": 100,
                    "backPressureDataSizeThreshold": "16 MB",
                },
            })

    def service_state(self, state):
        services = self.services()
        for item in services.values():
            if item["component"]["state"] != state:
                self.request("PUT", f"/controller-services/{item['id']}/run-status", {
                    "revision": item["revision"], "state": state, "disconnectedNodeAcknowledged": False,
                })
        for _ in range(20):
            states = {name: entity["component"]["state"] for name, entity in self.services().items()}
            if all(value == state for value in states.values()):
                return
            time.sleep(0.5)
        raise RuntimeError(f"NiFi did not reach controller service state {state}: {states}")

    def processor_state(self, state):
        processors = self.processors()
        if all(item["component"]["state"] == state for item in processors.values()):
            return
        if state == "RUNNING":
            for _ in range(20):
                invalid = {
                    name: item["component"].get("validationErrors", [])
                    for name, item in self.processors().items() if item.get("status", {}).get("validationStatus") != "VALID"
                    and item["component"].get("validationStatus") != "VALID"
                }
                if not invalid:
                    break
                time.sleep(0.5)
            else:
                raise RuntimeError(f"NiFi processor validation failed: {invalid}")
        self.request("PUT", f"/flow{self.group_path}", {
            "id": self.group_id, "state": state, "disconnectedNodeAcknowledged": False,
        })
        for _ in range(20):
            states = {name: item["component"]["state"] for name, item in self.processors().items()}
            if all(actual == state for actual in states.values()):
                return
            time.sleep(0.5)
        raise RuntimeError(f"NiFi did not reach processor state {state}: {states}")

    def export(self, path, secret):
        export = self.request("GET", f"{self.group_path}/download?includeReferencedServices=true")
        content = json.dumps(export, indent=2) + "\n"
        if secret and secret in content:
            raise RuntimeError("The MinIO secret appeared in the export. No JSON file was written.")
        path.write_text(content, encoding="utf-8")

    def bulletins(self):
        board = self.request("GET", f"/flow/bulletin-board?groupId={self.group_id}&limit=100")
        return [item["bulletin"] for item in board["bulletinBoard"]["bulletins"]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("up", "stop", "export"))
    args = parser.parse_args()
    flow = DemoFlow(NiFi())
    if args.action == "stop":
        flow.processor_state("STOPPED")
        flow.service_state("DISABLED")
        print(f"Stopped the demo group {flow.group_id}.")
        return
    credentials = dict(line.split("=", 1) for line in Path(".env").read_text().splitlines() if line.strip())
    if args.action == "up":
        flow.ensure_group()
        services, processors = flow.ensure_components()
        flow.ensure_context(credentials, services["Local MinIO credentials"])
        flow.configure_services(flow.services())
        processors = flow.configure_processors(flow.processors(), services)
        flow.ensure_connections(processors)
        flow.service_state("ENABLED")
        flow.processor_state("RUNNING")
        print(f"NiFi demo running at {NIFI_URL}/nifi/#/process-groups/{flow.group_id}")
    output = Path("flow-definition.json")
    flow.export(output, credentials["MINIO_ROOT_PASSWORD"])
    print(f"Exported {output}.")


if __name__ == "__main__":
    main()
