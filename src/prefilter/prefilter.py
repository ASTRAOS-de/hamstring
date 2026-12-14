import datetime
import os
import sys
import uuid
import asyncio
import marshmallow_dataclass

sys.path.append(os.getcwd())
from src.base.clickhouse_kafka_sender import ClickHouseKafkaSender
from src.base.data_classes.batch import Batch
from src.base.logline_handler import LoglineHandler
from src.base.kafka import (
    ExactlyOnceKafkaProduceHandler,
    ExactlyOnceKafkaConsumeHandler,
    KafkaMessageFetchException,
)
from src.base.log_config import get_logger
from src.base.execution import (
    create_pipeline_executor,
    run_thread_worker_pool,
    start_pipeline_worker_replicas,
)
from src.base.utils import (
    setup_config,
    get_zeek_sensor_topic_base_names,
    generate_collisions_resistant_uuid,
)

module_name = "log_filtering.prefilter"
logger = get_logger(module_name)

config = setup_config()

CONSUME_TOPIC_PREFIX = config["environment"]["kafka_topics_prefix"]["pipeline"][
    "batch_sender_to_prefilter"
]
PRODUCE_TOPIC_PREFIX = config["environment"]["kafka_topics_prefix"]["pipeline"][
    "prefilter_to_inspector"
]

SENSOR_PROTOCOLS = get_zeek_sensor_topic_base_names(config)
PREFILTERS = config["pipeline"]["log_filtering"]
INSPECTORS = config["pipeline"]["data_inspection"]
COLLECTORS = [
    collector for collector in config["pipeline"]["log_collection"]["collectors"]
]


class Prefilter:
    """Main component of the Log Filtering stage to process and filter batches

    Consumes batches from the Log Collection stage and applies relevance-based filtering
    using the :class:`LoglineHandler`. Filters out irrelevant loglines and forwards only relevant
    data to the next pipeline stage for anomaly detection.
    """

    def __init__(
        self,
        validation_config,
        consume_topic,
        produce_topics,
        relevance_function_name,
    ):
        """Initializes a new ``Prefilter`` instance with the specified configuration.

        Args:
            validation_config (list): Configuration for validating log line fields
            consume_topic (str): Kafka topic to consume data from
            produce_topics (list[str]): Kafka topics to produce filtered data to
            relevance_function_name (str): Name of the relevance function to apply

        """
        self.name = None
        self.consume_topic = consume_topic
        self.produce_topics = produce_topics
        self.batch_id = None
        self.begin_timestamp = None
        self.end_timestamp = None
        self.subnet_id = None
        self.parent_row_id = None
        self.relevance_function_name = relevance_function_name

        self.unfiltered_data = []
        self.filtered_data = []

        self.logline_handler = LoglineHandler(validation_config)
        self.kafka_consume_handler = ExactlyOnceKafkaConsumeHandler(
            self.consume_topic, stage=module_name
        )
        self.kafka_produce_handler = ExactlyOnceKafkaProduceHandler()
        self.monitoring_kafka_producer = ClickHouseKafkaSender.create_shared_producer()

        # databases
        self.batch_tree = ClickHouseKafkaSender(
            "batch_tree", self.monitoring_kafka_producer
        )
        self.batch_timestamps = ClickHouseKafkaSender(
            "batch_timestamps", self.monitoring_kafka_producer
        )
        self.logline_timestamps = ClickHouseKafkaSender(
            "logline_timestamps", self.monitoring_kafka_producer
        )
        self.fill_levels = ClickHouseKafkaSender(
            "fill_levels", self.monitoring_kafka_producer
        )

        self.fill_levels.insert(
            dict(
                timestamp=datetime.datetime.now(),
                stage=module_name,
                entry_type="total_loglines",
                entry_count=0,
            )
        )

    def get_and_fill_data(self, source_message=None) -> None:
        """Retrieves and processes new data from Kafka.

        This method:
        1. Clears any existing data
        2. Consumes a new batch of data from Kafka
        3. Extracts batch metadata (ID, timestamps, subnet ID)
        4. Stores the unfiltered data internally
        5. Records processing timestamps and metrics

        Note:
            This method blocks until data is available on the Kafka topic.
            Empty batches are handled gracefully but logged for monitoring.
        """

        self.clear_data()  # clear in case we already have data stored
        key, data = self.kafka_consume_handler.consume_as_object(source_message)
        self.subnet_id = key
        if data.data:
            self.parent_row_id = data.batch_tree_row_id
            self.batch_id = data.batch_id
            self.begin_timestamp = data.begin_timestamp
            self.end_timestamp = data.end_timestamp
            self.unfiltered_data = data.data
        self.batch_timestamps.insert(
            dict(
                batch_id=self.batch_id,
                stage=module_name,
                instance_name=self.name,
                status="in_process",
                timestamp=datetime.datetime.now(),
                is_active=True,
                message_count=len(self.unfiltered_data),
            )
        )

        row_id = generate_collisions_resistant_uuid()

        self.batch_tree.insert(
            dict(
                batch_row_id=row_id,
                stage=module_name,
                instance_name=self.name,
                status="in_process",
                timestamp=datetime.datetime.now(),
                parent_batch_row_id=self.parent_row_id,
                batch_id=self.batch_id,
            )
        )

        self.fill_levels.insert(
            dict(
                timestamp=datetime.datetime.now(),
                stage=module_name,
                entry_type="total_loglines",
                entry_count=len(self.unfiltered_data),
            )
        )

        if not self.unfiltered_data:
            logger.info(
                f"Received message:\n"
                f"    ⤷  Empty data field: No unfiltered data available. subnet_id: '{self.subnet_id}'"
            )
        else:
            logger.info(
                f"{self.consume_topic} Received message:\n"
                f"    ⤷  Contains data field of {len(self.unfiltered_data)} message(s) with "
                f"subnet_id: '{self.subnet_id}'."
            )

    def _record_logline_status(self, logline, status):
        self.logline_timestamps.insert(
            dict(
                logline_id=uuid.UUID(logline.get("logline_id")),
                stage=module_name,
                status=status,
                timestamp=datetime.datetime.now(),
                is_active=False,
            )
        )

    def _relevance_candidates(self):
        return self.unfiltered_data

    def check_data_relevance_using_rules(self) -> None:
        """Apply the configured relevance rule and record discarded loglines."""
        for logline in self._relevance_candidates():
            if self.logline_handler.check_relevance(
                logline_dict=logline, function_name=self.relevance_function_name
            ):
                self.filtered_data.append(logline)
            else:
                self._record_logline_status(logline, "filtered_out")

        self.fill_levels.insert(
            dict(
                timestamp=datetime.datetime.now(),
                stage=module_name,
                entry_type="total_loglines",
                entry_count=len(self.filtered_data),
            )
        )

    def send_filtered_data(self):
        """Sends the filtered data to the configured Kafka topics.

        This method:
        1. Verifies there is filtered data to send
        2. Prepares the data in the required batch format
        3. Records completion timestamps in the database
        4. Sends the data to all configured produce topics

        Raises:
            ValueError: If there is no filtered data to send
        """

        row_id = generate_collisions_resistant_uuid()

        if not self.filtered_data:
            logger.debug("Failed to send data: No filtered data.")
            return
        data_to_send = {
            "batch_tree_row_id": row_id,
            "batch_id": self.batch_id,
            "begin_timestamp": self.begin_timestamp,
            "end_timestamp": self.end_timestamp,
            "data": self.filtered_data,
        }

        # important to finish before sending, otherwise inspector can process before finished here!
        self.batch_timestamps.insert(
            dict(
                batch_id=self.batch_id,
                stage=module_name,
                instance_name=self.name,
                status="finished",
                timestamp=datetime.datetime.now(),
                is_active=True,
                message_count=len(self.filtered_data),
            )
        )

        self.batch_tree.insert(
            dict(
                batch_row_id=row_id,
                stage=module_name,
                instance_name=self.name,
                status="finished",
                timestamp=datetime.datetime.now(),
                parent_batch_row_id=self.parent_row_id,
                batch_id=self.batch_id,
            )
        )

        self.fill_levels.insert(
            dict(
                timestamp=datetime.datetime.now(),
                stage=module_name,
                entry_type="total_loglines",
                entry_count=0,
            )
        )

        batch_schema = marshmallow_dataclass.class_schema(Batch)()
        for topic in self.produce_topics:

            self.kafka_produce_handler.produce(
                topic=topic,
                data=batch_schema.dumps(data_to_send),
                key=self.subnet_id,
            )

        logger.info(
            f"Filtered data was successfully sent:\n"
            f"    ⤷  Contains data field of {len(self.filtered_data)} message(s). Originally: "
            f"{len(self.unfiltered_data)} message(s). Belongs to subnet_id '{self.subnet_id}'."
        )

    def clear_data(self) -> None:
        """Clears all data from the internal data structures.

        Resets both unfiltered_data and filtered_data lists to empty state,
        preparing for the next batch processing cycle.
        """
        self.unfiltered_data = []
        self.filtered_data = []

    def _consume_batch(self):
        return self.kafka_consume_handler.consume_batch()

    def bootstrap_prefiltering_process(self):
        """Runs the main prefiltering process loop.

        This method implements an infinite loop that:
        1. Fetches new data from Kafka
        2. Filters the data for relevance
        3. Sends the filtered data to inspectors

        """
        while True:
            source_messages = self._consume_batch()
            if not source_messages:
                continue

            with self.kafka_produce_handler.transaction_batch(
                self.kafka_consume_handler, source_messages
            ):
                for source_message in source_messages:
                    try:
                        self.get_and_fill_data(source_message)
                        self.check_data_relevance_using_rules()
                        self.send_filtered_data()
                    finally:
                        self.clear_data()

    async def start(self):  # pragma: no cover
        """Starts the ``Prefilter`` processing loop.

        This method:
        1. Logs startup information
        2. Runs the main processing loop in a separate thread
        3. Handles graceful shutdown on interruption

        Args:
            one_iteration (bool): If True, processes only one batch (for testing). Default: False

        """
        loop = asyncio.get_running_loop()
        logger.info(
            "Prefilter started:\n"
            f"    ⤷  receiving on Kafka topic '{self.consume_topic}'"
        )
        executor = create_pipeline_executor(config, module_name, self.name)
        try:
            await loop.run_in_executor(executor, self.bootstrap_prefiltering_process)
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
        logger.info("Closing down Prefilter...")
        self.clear_data()


class DNSAllowlistPrefilter(Prefilter):
    """Apply the configured DNS allowlist before the relevance rule."""

    def __init__(
        self,
        validation_config,
        consume_topic,
        produce_topics,
        relevance_function_name,
        dns_allowlist_config,
    ):
        from src.prefilter.dns_allowlist import DNSAllowlist

        self.dns_allowlist = DNSAllowlist(dns_allowlist_config)
        super().__init__(
            validation_config, consume_topic, produce_topics, relevance_function_name
        )

    def _consume_batch(self):
        self.dns_allowlist.refresh()
        return super()._consume_batch()

    def _relevance_candidates(self):
        for logline, benign in zip(
            self.unfiltered_data, self.dns_allowlist.match(self.unfiltered_data)
        ):
            if benign:
                self._record_logline_status(logline, "benign")
            else:
                yield logline


def build_prefilter_worker(
    validation_config,
    consume_topic,
    produce_topics,
    relevance_function_name,
    prefilter_name,
    worker_id=None,
    dns_allowlist_config=None,
):
    worker_config = dict(
        validation_config=validation_config,
        consume_topic=consume_topic,
        produce_topics=produce_topics,
        relevance_function_name=relevance_function_name,
    )
    if dns_allowlist_config and dns_allowlist_config.get("enabled", False):
        worker = DNSAllowlistPrefilter(
            **worker_config, dns_allowlist_config=dns_allowlist_config
        )
    else:
        worker = Prefilter(**worker_config)
    worker.name = prefilter_name
    worker.worker_id = worker_id
    return worker


def run_prefilter_worker_process(
    process_index,
    threads_per_process,
    validation_config,
    consume_topic,
    produce_topics,
    relevance_function_name,
    prefilter_name,
    dns_allowlist_config=None,
):
    def worker_factory(worker_id):
        return build_prefilter_worker(
            validation_config=validation_config,
            consume_topic=consume_topic,
            produce_topics=produce_topics,
            relevance_function_name=relevance_function_name,
            prefilter_name=prefilter_name,
            worker_id=worker_id,
            dns_allowlist_config=dns_allowlist_config,
        )

    run_thread_worker_pool(
        worker_factory=worker_factory,
        target_name="bootstrap_prefiltering_process",
        module_name=module_name,
        instance_name=prefilter_name,
        process_index=process_index,
        threads_per_process=threads_per_process,
    )


async def main() -> None:
    """Creates and starts all configured Prefilter instances.

    This function:
    1. Iterates through all prefilter configurations defined in config.yaml
    2. For each prefilter:
        - Determines the relevance function to use
        - Sets up the validation configuration based on the config.yaml
        - Determines the topics to consume from and produce to
        - Creates an according ``Prefilter`` instance
        - Runs the ``start`` method

    """
    tasks = []
    for prefilter in PREFILTERS:
        relevance_function_name = prefilter["relevance_method"]
        collectors = [
            collector
            for collector in COLLECTORS
            if collector["name"] == prefilter["collector_name"]
        ]
        validation_config = [
            item
            for collector in collectors
            for item in collector["required_log_information"]
        ]
        dns_allowlist_config = prefilter.get("dns_allowlist")
        if (
            dns_allowlist_config
            and dns_allowlist_config.get("enabled", False)
            and not any(
                collector.get("protocol_base") == "dns" for collector in collectors
            )
        ):
            raise ValueError(
                f"{prefilter['name']}: dns_allowlist requires a DNS collector"
            )
        consume_topic = f"{CONSUME_TOPIC_PREFIX}-{prefilter['name']}"
        produce_topics = [
            f"{PRODUCE_TOPIC_PREFIX}-{inspector['name']}"
            for inspector in INSPECTORS
            if prefilter["name"] == inspector["prefilter_name"]
        ]

        def worker_factory(
            worker_id,
            validation_config=validation_config,
            consume_topic=consume_topic,
            produce_topics=produce_topics,
            relevance_function_name=relevance_function_name,
            prefilter_name=prefilter["name"],
            dns_allowlist_config=dns_allowlist_config,
        ):
            return build_prefilter_worker(
                validation_config=validation_config,
                consume_topic=consume_topic,
                produce_topics=produce_topics,
                relevance_function_name=relevance_function_name,
                prefilter_name=prefilter_name,
                worker_id=worker_id,
                dns_allowlist_config=dns_allowlist_config,
            )

        tasks.append(
            asyncio.create_task(
                start_pipeline_worker_replicas(
                    config=config,
                    module_name=module_name,
                    instance_name=prefilter["name"],
                    worker_factory=worker_factory,
                    target_name="bootstrap_prefiltering_process",
                    process_entrypoint=run_prefilter_worker_process,
                    process_args=(
                        validation_config,
                        consume_topic,
                        produce_topics,
                        relevance_function_name,
                        prefilter["name"],
                        dns_allowlist_config,
                    ),
                )
            )
        )
    await asyncio.gather(*tasks)


if __name__ == "__main__":  # pragma: no cover
    asyncio.run(main())
