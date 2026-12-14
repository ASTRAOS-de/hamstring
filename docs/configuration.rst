Logline format configuration
............................

If a wants to add a new inspector or detector, it might be necessary to adapt the logline formats, if the preexisting ones do not contain the needed information.
To do so, one can adapt or define logcollector formats in the main configuration file (``config.yaml``) under ``pipeline.log_collection.collectors.[collector_name].required_log_information``.
Adding a new logcollector enables prefilters (and later on onspectors and detectors) to consume from a new Kafka topic.

Currently, we support timestamps, IP addresses, regular expressions, and list-based validation for data fields in a logline.
For example, a logline for the DNS protocol might look like this:

.. code-block:: console

   2025-04-04T14:45:32.458123Z NXDOMAIN 192.168.3.152 10.10.0.3 test.com AAAA 192.168.15.34 196b

Field Definition Structure
^^^^^^^^^^^^^^^^^^^^^^^^^^

Each list entry of the parameter defines one field of the input logline, and the order of the entries corresponds to the
order of the values in each logline. Each list entry itself consists of a list with
two to four entries depending on the field type. For example, a field definition might look like this:

.. code-block:: console

   [ "status_code", ListItem, [ "NOERROR", "NXDOMAIN" ], [ "NXDOMAIN" ] ]

Field Names and Requirements
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The first entry of each field definition always corresponds to the name of the field. Certain field names are required
for proper pipeline operation, while others are forbidden as they are reserved for internal use.

.. list-table:: Required and forbidden field names
   :header-rows: 1
   :widths: 15 50

   * - Required
     - ``ts``, ``src_ip``
   * - Forbidden
     - ``logline_id``, ``batch_id``

**Required fields** must be present in the configuration as they are essential for pipeline processing.
**Forbidden fields** are reserved for internal communication and cannot be used as custom field names.

Field Types and Validation
^^^^^^^^^^^^^^^^^^^^^^^^^^

The second entry specifies the type of the field. Depending on the type defined, the method for defining
validation parameters varies. The third and fourth entries change depending on the type.

There are four field types available:

.. list-table:: Field types
   :header-rows: 1
   :widths: 20 25 20 35

   * - Field type
     - Format of 3rd entry
     - Format of 4th entry
     - Description
   * - ``Timestamp``
     - Timestamp format string
     - *(not used)*
     - Validates timestamp fields using Python's strptime format. Automatically converts to ISO format for internal processing.
       Example: ``"%Y-%m-%dT%H:%M:%S.%fZ"``
   * - ``IpAddress``
     - *(not used)*
     - *(not used)*
     - Validates IPv4 and IPv6 addresses. No additional parameters required.
   * - ``RegEx`` (Regular Expression)
     - RegEx pattern as string
     - *(not used)*
     - Validates field content against a regular expression pattern. If the pattern matches, the field is valid.
   * - ``ListItem``
     - List of allowed values
     - List of relevant values *(optional)*
     - Validates field values against an allowed list. Optionally defines relevant values for filtering in later pipeline stages.
       All relevant values must also be in the allowed list. If not specified, all allowed values are deemed relevant.

Configuration Examples
^^^^^^^^^^^^^^^^^^^^^^

Here are examples for each field type:

.. code-block:: yaml

   logline_format:
     - [ "timestamp", Timestamp, "%Y-%m-%dT%H:%M:%S.%fZ" ]
     - [ "status_code", ListItem, [ "NOERROR", "NXDOMAIN" ], [ "NXDOMAIN" ] ]
     - [ "client_ip", IpAddress ]
     - [ "domain_name", RegEx, '^(?=.{1,253}$)((?!-)[A-Za-z0-9-]{1,63}(?<!-)\.)' ]
     - [ "record_type", ListItem, [ "A", "AAAA" ] ]


Logging Configuration
.....................

The following parameters control the logging behavior.

.. list-table:: ``logging`` Parameters
   :header-rows: 1
   :widths: 15 50

   * - Parameter
     - Description
   * - base
     - The ``debug`` field enables debug-level logging if set to ``true`` for all files, that do not contain the main modules.
   * - modules
     - For each module, the ``debug`` field can be set to show debug-level logging messages.

If a ``debug`` field is set to ``false``, only info-level logging is shown. By default, all the fields are set to ``false``.


Pipeline Configuration
......................

The following parameters control the behavior of each stage of the HAMSTRING pipeline, including the
functionality of the modules.

``pipeline.acceleration``
^^^^^^^^^^^^^^^^^^^^^^^^^

Controls optional hardware acceleration for modules that support accelerated execution. Values from
``default`` are used unless a configured inspector or detector overrides them with its own
``acceleration`` block.

.. list-table:: Acceleration options
   :header-rows: 1
   :widths: 30 20 50

   * - Parameter
     - Default Value
     - Description
   * - ``enabled``
     - ``true``
     - Enables accelerated execution where a module supports it.
   * - ``fallback_to_cpu``
     - ``true``
     - Allows a module to continue on CPU if the requested accelerator is unavailable.
   * - ``log_device``
     - ``true``
     - Logs the selected acceleration device during startup.
   * - ``default.device``
     - ``auto``
     - Default device selection. Use ``auto`` for automatic detection, or a module-supported device name.
   * - ``default.backend``
     - ``auto``
     - Default acceleration backend. Use ``auto`` for module-specific automatic backend selection.
   * - ``default.batch_size``
     - ``auto``
     - Default accelerated inference batch size.

``pipeline.resilience``
^^^^^^^^^^^^^^^^^^^^^^^

Controls retry behavior around transient startup and infrastructure errors.

.. list-table:: Retry options
   :header-rows: 1
   :widths: 30 20 50

   * - Parameter
     - Default Value
     - Description
   * - ``retry.initial_delay_seconds``
     - ``1.0``
     - Delay before the first retry.
   * - ``retry.max_delay_seconds``
     - ``30.0``
     - Maximum delay between retries.
   * - ``retry.backoff_multiplier``
     - ``2.0``
     - Multiplier used for exponential backoff.
   * - ``retry.jitter_seconds``
     - ``0.25``
     - Random jitter added to retry delays.
   * - ``retry.log_every_attempts``
     - ``5``
     - Log every nth retry attempt while a dependency is still unavailable.

``pipeline.scaling``
^^^^^^^^^^^^^^^^^^^^

Controls how many independent workers each pipeline module starts. Each worker owns its own Kafka
consumer and producer, so workers consuming the same topic join the same Kafka consumer group and can
process different partitions in parallel. Values from ``defaults`` apply to every module and can be
overridden per module under ``modules``. Modules that run several configured instances can also override
an individual instance under ``instances``.

Scaling is resolved in this order:

#. ``pipeline.scaling.defaults``
#. ``pipeline.scaling.modules.<module-name>``
#. ``pipeline.scaling.modules.<module-name>.instances.<instance-name>``

The instance names are the configured pipeline object names, not Docker service names. For example,
``log_collection.collector.instances.dga_collector`` applies only to the collector whose
``pipeline.log_collection.collectors[].name`` is ``dga_collector``.

.. code-block:: yaml

   pipeline:
     scaling:
       defaults:
         executor: thread
         max_workers: 1
       modules:
         log_collection.collector:
           executor: thread
           max_workers: 2
           instances:
             dga_collector:
               threads: 4
         data_analysis.detector:
           executor: process
           processes: 2
         pipeline.alerter:
           executor: hybrid
           processes: 2
           threads_per_process: 4

.. list-table:: Scaling options
   :header-rows: 1
   :widths: 25 20 55

   * - Parameter
     - Default
     - Description
   * - ``executor``
     - ``thread``
     - Worker model. Valid values are ``thread``, ``process``, and ``hybrid``.
   * - ``threads``
     - ``1``
     - Number of thread workers for ``executor: thread``. In ``executor: hybrid``, this is accepted as an alias for ``threads_per_process``.
   * - ``threads_per_process``
     - ``1``
     - Number of thread workers inside each process for ``executor: hybrid``.
   * - ``processes``
     - ``1``
     - Number of worker processes for ``executor: process`` or ``executor: hybrid``.
   * - ``max_workers``
     - ``1``
     - Backwards-compatible worker-count alias. For ``thread`` it maps to ``threads``; for pure ``process`` it maps to ``processes``.
   * - ``workers``
     - ``1``
     - Alias for ``max_workers``.
   * - ``instances``
     - none
     - Per-configured-instance overrides. The nested keys must match the instance names listed below.

``thread`` mode starts ``threads`` independent workers in the service process. ``process`` mode starts
``processes`` worker processes with one worker each. ``hybrid`` mode starts ``processes`` processes with
``threads_per_process`` worker threads inside each process.

If ``executor`` is omitted, HAMSTRING infers it from the worker-count keys:

* ``threads`` only: ``thread``
* ``processes`` only: ``process``
* ``processes`` and ``threads`` or ``threads_per_process``: ``hybrid``

For example, this starts two processes with four Kafka-consuming workers in each process:

.. code-block:: yaml

   pipeline:
     scaling:
       modules:
         data_analysis.detector:
           executor: hybrid
           processes: 2
           threads_per_process: 4

This is equivalent, because ``threads`` is an alias for ``threads_per_process`` in hybrid mode:

.. code-block:: yaml

   pipeline:
     scaling:
       modules:
         data_analysis.detector:
           processes: 2
           threads: 4

Per-instance overrides are useful when one configured stage is more expensive than another. This example
uses hybrid mode for all log collectors, but gives the ``dga_collector`` fewer workers and the
``domainator_collector`` pure process workers:

.. code-block:: yaml

   pipeline:
     scaling:
       modules:
         log_collection.collector:
           executor: hybrid
           processes: 2
           threads_per_process: 4
           instances:
             dga_collector:
               processes: 1
               threads_per_process: 2
             domainator_collector:
               executor: process
               processes: 3

The effective number of Kafka consumers for one configured pipeline instance is:

.. code-block:: text

   Docker service replicas * processes * threads_per_process

For ``thread`` mode, ``processes`` is ``1``. For pure ``process`` mode, ``threads_per_process`` is ``1``.
The consumed Kafka topic needs at least that many partitions to keep every worker busy. HAMSTRING requests
at least the local worker count when creating or expanding topics; set ``NUMBER_OF_INSTANCES`` on the
service when Docker Compose replicas are used so topic creation can account for the replica count as well.

.. list-table:: Module and instance keys
   :header-rows: 1
   :widths: 30 30 40

   * - Module key
     - Instance keys
     - Example
   * - ``log_storage.logserver``
     - Full consumed input topic name. Without an instance override, the module setting applies to every logserver protocol topic.
     - ``pipeline-logserver_in-dns`` when the ``logserver_in`` topic prefix is ``pipeline-logserver_in`` and the protocol is ``dns``.
   * - ``log_collection.collector``
     - ``pipeline.log_collection.collectors[].name``
     - ``dga_collector``, ``domainator_collector``
   * - ``log_filtering.prefilter``
     - ``pipeline.log_filtering[].name``
     - ``dga_filter``, ``domainator_filter``
   * - ``data_inspection.inspector``
     - ``pipeline.data_inspection[].name``
     - ``dga_inspector``, ``domainator_inspector``
   * - ``data_analysis.detector``
     - ``pipeline.data_analysis[].name``
     - ``RF-dga_detector``, ``domainator``
   * - ``pipeline.alerter``
     - ``generic`` and ``pipeline.alerting.plugins[].name``
     - ``generic``, ``attributor``
   * - ``monitoring.agent``
     - No per-instance key by default.
     - Configure the module key directly.

Docker Compose service replicas are configured separately from ``pipeline.scaling``. Compose replicas add
more containers; ``pipeline.scaling`` adds more workers inside each container. Both forms of scaling use the
same Kafka consumer group for the same stage/topic.

For local Docker Compose runs, scale services with ``docker compose up --scale``:

.. code-block:: console

   $ HOST_IP=127.0.0.1 docker compose -f docker/docker-compose.yml --profile prod up --scale logcollector=3 --scale detector=2

For the development profile, use the ``-dev`` service names from ``docker/docker-compose.yml``:

.. code-block:: console

   $ HOST_IP=127.0.0.1 docker compose -f docker/docker-compose.yml --profile dev up --scale logcollector-dev=3 --scale detector-dev=2

The compose fragments under ``docker/docker-compose/dev`` and ``docker/docker-compose/prod`` also contain
``deploy.replicas`` fields. Those fields document the intended replica count and are used by orchestrators
that honor Compose ``deploy`` settings. For portable local Compose usage, prefer the explicit ``--scale``
flag and keep ``NUMBER_OF_INSTANCES`` aligned with the replica count:

.. code-block:: yaml

   services:
     detector:
       environment:
         - GROUP_ID=data_analysis
         - NUMBER_OF_INSTANCES=2

.. code-block:: console

   $ HOST_IP=127.0.0.1 docker compose -f docker/docker-compose.yml --profile prod up --scale detector=2

With this example and the hybrid detector config shown above, the detector starts
``2 Docker replicas * 2 processes * 4 threads_per_process = 16`` Kafka consumers.

For Docker Swarm, deploy the dedicated stack file instead of the local Compose
profiles:

.. code-block:: console

   $ docker swarm init --advertise-addr <manager-ip>
   $ HAMSTRING_ROOT="$PWD" docker stack deploy -c docker/docker_swarm/docker-compose.swarm.yml hamstring

Set ``--advertise-addr`` to the manager IP address that worker nodes and
published services should use.

The Swarm file reads replica counts such as ``LOGSERVER_REPLICAS``,
``LOGCOLLECTOR_REPLICAS``, ``PREFILTER_REPLICAS``, ``INSPECTOR_REPLICAS``,
``DETECTOR_REPLICAS``, ``ALERTER_REPLICAS``, and ``ZEEK_REPLICAS``. It also
accepts image tags, published ports, and placement constraints through
environment variables, for example ``HAMSTRING_DETECTOR_IMAGE_TAG``,
``GRAFANA_PORT``, and ``DETECTOR_PLACEMENT_CONSTRAINT``.

``pipeline.log_storage``
^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: ``logserver`` Parameters
   :header-rows: 1
   :widths: 30 20 50

   * - Parameter
     - Default Value
     - Description
   * - input_file
     - ``"/opt/file.txt"``
     - Path of the input file, to which data is appended during usage.

       Keep this setting unchanged when using Docker. Mount a different host file with
       ``LOGSERVER_INPUT_PATH`` instead.

``pipeline.log_collection``
^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: ``collectors`` Parameters
   :header-rows: 1
   :widths: 30 70

   * - Parameter
     - Description
   * - name
     - A unique name amongst the ``collectors`` configurations top identify the collector instance.
   * - protocol_base
     - The lowercase protocol name to ingest data from. Currently supported: ``dns`` and ``http``.
   * - required_log_information
     - Defines the expected format for incoming log lines. See the :doc:`configuration` page for more
       details.

Each log_collector has a BatchHandler instance. Default confgurations for all Batch handlers are defined in ``pipeline.log_collection.default_batch_handler_config``.
You can override these values for each logcollector instance by adjusting the values inside the ``pipeline.log_collection.collectors.[collector_instance].batch_handler_config_override``.
The following list shows the available configuration options.

.. list-table:: ``batch_handler`` Parameters
   :header-rows: 1
   :widths: 30 20 50

   * - Parameter
     - Default Value
     - Description
   * - batch_size
     - ``10000``
     - Number of entries in a Batch, at which it is sent due to reaching the maximum fill state.
   * - batch_timeout
     - ``30.0``
     - Time after which a Batch is sent. Mainly relevant for Batches that only contain a small number of entries, and
       do not reach the size limit for a longer time period.
   * - subnet_id.ipv4_prefix_length
     - ``24``
     - The number of bits to trim from the client's IPv4 address for use as `Subnet ID`.
   * - subnet_id.ipv6_prefix_length
     - ``64``
     - The number of bits to trim from the client's IPv6 address for use as `Subnet ID`.




``pipeline.log_filtering``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: ``prefilter`` Parameters
   :header-rows: 1
   :widths: 30 70

   * - Parameter
     - Description
   * - name
     - A unique name amongst the prefilter configurations top identify the prefitler instance.
   * - relevance_method
     - The name of the method used to to check if a given logline is relevant for further inspection.
       This check can be skipped by choosing ``"no_relevance_check"``.
       Available configurations are: ``"no_relevance_check"``, ``"check_dga_relevance"``, and
       ``"check_domainator_relevance"``. The Domainator method uses an offline Public Suffix List and forwards only
       names with a subdomain above the registrable domain; for example, ``api.amazon.co.uk`` passes while
       ``amazon.co.uk`` does not.
   * - collector_name
     - The name of the collector configuration the prefilter consumes data from. The same collector name can be referenced in multiple prefilter configurations.
   * - dns_allowlist
     - Optional allowlist settings for this DNS prefilter. Omit the block or set ``enabled: false`` to disable it.

DNS allowlisting
~~~~~~~~~~~~~~~~

Set ``dns_allowlist.enabled: true`` on each DNS prefilter that should use the allowlist.
That prefilter marks matching requests with a terminal ``benign`` status in the existing
logline monitoring data and skips them before its relevance rule. The feature works with both
live network input and static PCAP replay.

.. code-block:: yaml

   pipeline:
     log_filtering:
       - name: domainator_filter
         relevance_method: check_domainator_relevance
         collector_name: domainator_collector
         dns_allowlist:
           enabled: true
           files:
             - /app/dns-allowlists/approved.txt
           urls:
             - https://lists.example.org/dns-allowlist.txt
           refresh_minutes: 60
           capture:
             name: known-benign-baseline
             start_at: "2026-01-15T12:00:00Z"
             minutes: 10
             refresh_seconds: 30

Use any combination of the three sources. For a manually maintained local list, set
``enabled: true``, add the file under ``files``, and omit ``capture``. The prefilter loads
local files at startup. Omit ``urls`` for offline operation. Online lists are fetched before
polling for DNS batches and refreshed every ``refresh_minutes``. If a refresh fails, the
worker keeps the last successfully loaded list for that URL.

Files and online feeds use UTF-8 text with one domain per line. The prefilter ignores blank
lines and ``#`` comments, logs malformed entries, and loads the valid entries from the same
source. An online feed containing only malformed entries leaves its last loaded rules in use.
An ``example.org`` rule matches the domain itself and its subdomains at any depth, such as
``a.b.example.org``. Use ``*.example.org`` to match only its subdomains. Case and a final DNS
root dot are ignored. The allowlist accepts underscore labels such as ``_sip._tcp.example.org``
when those names reach the prefilter. The bundled DNS collectors accept A and AAAA queries with
hostname-style names. Captured entries always match exact query names.

**Capture from live DNS traffic**

1. In ``pipeline.zeek.sensors.<sensor>``, set ``static_analysis: false``, choose the network
   interface under ``interfaces``, and include ``dns`` under ``protocols``.
2. Set ``dns_allowlist.enabled: true`` on each participating prefilter. Choose a new
   ``capture.name``, set ``capture.start_at`` to when the known-benign live traffic begins,
   and set ``capture.minutes`` to its duration. Use the same values across replicas and
   start the prefilters before the baseline traffic is ingested.
3. Keep the same capture name afterward. Set ``capture.minutes: 0`` to run in reuse-only
   mode. The shared list is loaded into memory and refreshed periodically.

**Capture from a PCAP and reuse the baseline**

1. In ``pipeline.zeek.sensors.<sensor>``, set ``static_analysis: true`` and include ``dns``
   under ``protocols``. Put the known-benign PCAP in ``data/test_pcaps`` for the bundled
   Docker Compose setup.
2. Enable ``dns_allowlist`` on the prefilter and choose a new ``capture.name``. Set
   ``capture.start_at`` to the baseline PCAP's recorded DNS start time and choose a positive
   ``capture.minutes``. Start the prefilters with those settings, then replay the baseline
   PCAP. Replay speed has no effect on the window length.
3. To analyze a separate PCAP, keep the same ``capture.name`` and set ``capture.minutes: 0``.
   Restart the prefilter with those settings, then replay the new PCAP. Matching names are
   marked ``benign`` and skipped downstream.

**Combine saved baselines**

Capture separately timed PCAPs or live sessions under different ``capture.name`` values.
To use the combined set of learned names, list the captures under ``capture.names`` on each
DNS prefilter that should use them.

.. code-block:: yaml

   dns_allowlist:
     enabled: true
     capture:
       names: [pcap-a, pcap-b, office-live]

Use the same list on multiple prefilters to share their allowlist, or give each prefilter its
own selection. To use every baseline in ClickHouse, set ``capture.all_baselines: true`` and
omit ``capture.names``. This includes baselines created later when the prefilter next refreshes.

Omit ``minutes`` for reuse-only mode. To use saved baselines while learning another, add
``name``, ``start_at``, and a positive ``minutes`` to the same block. New observations are
saved to ``name``, which is also included in matching.

**Shared captures and scaling**

With ``capture.name``, ``capture.names``, or ``capture.all_baselines: true``, the prefilter uses
the ClickHouse service at ``environment.monitoring.clickhouse_server`` and the stack's
``CLICKHOUSE_USER`` and ``CLICKHOUSE_PASSWORD``. Configure replicas with the same ClickHouse
service and baseline selection.
New replicas load the selected baselines automatically and refresh them every
``capture.refresh_seconds`` (30 by default). DNS matching uses the in-memory set.

ClickHouse creates ``dns_allowlist_capture_domains`` from
``docker/create_tables/dns_allowlist_capture_domains.sql`` when it initializes a fresh data
volume. Apply the same script once before enabling capture on an existing volume. The
``CREATE TABLE IF NOT EXISTS`` statement preserves any baseline data already in the table.
For Docker Compose, run this from the repository root.

.. code-block:: bash

   docker compose -f docker/docker-compose.yml exec -T clickhouse-server \
     sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"' \
     < docker/create_tables/dns_allowlist_capture_domains.sql

For Swarm, apply the SQL to the stack's ClickHouse service with ``clickhouse-client``. From
the node hosting the ClickHouse task, you can also run the client in that task's container.

.. code-block:: bash

   docker exec -i <clickhouse-task-container> \
     sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"' \
     < docker/create_tables/dns_allowlist_capture_domains.sql

Active capture stores new names in batches. The shared window includes records timestamped
at or after ``capture.start_at`` and before ``start_at + minutes``. Use an ISO 8601 timestamp
with an explicit offset for the start. Use a new capture name for each baseline window. Set
``capture.minutes: 0`` or omit it to reuse an existing name with learning disabled. A failed
refresh keeps a worker's last loaded list. If an active capture insert fails, the input batch
remains uncommitted for replay after recovery.

File and URL lists can also be used without capture. To reuse an existing SQLite baseline,
configure ``capture.name: imported-baseline`` with ``capture.minutes: 0``. After the ClickHouse
table is ready, run this one-time import from a host with access to the old file. Point
``clickhouse-client`` at the same ClickHouse service as the prefilter.

.. code-block:: bash

   sqlite3 -readonly -separator $'\t' /path/to/capture.sqlite3 \
     "SELECT 'imported-baseline', CAST(ROUND(start * 1000000) AS INTEGER),
             CAST(ROUND(end * 1000000) AS INTEGER), domain
      FROM capture_window CROSS JOIN captured_domains" \
   | clickhouse-client --query 'INSERT INTO dns_allowlist_capture_domains (capture_name, window_start_us, window_end_us, domain) FORMAT TSV'

``pipeline.data_inspection``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: ``inspector`` Parameters
   :header-rows: 1
   :widths: 30 70

   * - Parameter
     - Description
   * - name
     - A unique name amongst the inspector configurations top identify the inspector instance.
   * - prefilter_name
     - The name of the prefitler configuration the inspector consumes data from. The same prefilter name can be referenced in multiple inspector configurations.
   * - inspector_module_name
     - Name of the python file in ``"src/inspector/plugins/"`` the inspector should use.
   * - inspector_class_name
     - Name of the class inside the ``inspector_module`` to use.



Inspectors can be added easily by implementing the base class for an inspector. More information is available at :ref:`inspection_stage`.
Each inspector might be needing additional configurations. These are also documented at :ref:`inspection_stage`.

To entirely skip the anomaly detection phase, you can set ``inspector_module_name: "no_inspector"`` and ``inspector_class_name: "NoInspector"``.

``pipeline.data_analysis``
^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: ``detector`` Parameters
   :header-rows: 1
   :widths: 30 20 50

   * - Parameter
     - Default Value
     - Description
   * - name
     -
     - A unique name amongst the detector configurations top identify the detector instance.
   * - inspector_name
     -
     - The name of the inspector configuration the detector consumes data from. The same inspector name can be referenced in multiple detector configurations. Omit this or set ``consume_from: detector`` when the detector consumes from another detector.
   * - consume_from
     - ``inspector``
     - Set to ``detector`` for detector instances that consume from the detector-to-detector topic instead of an inspector.
   * - detector_module_name
     -
     - Name of the python file in ``"src/detector/plugins/"`` the detector should use.
   * - detector_class_name
     -
     - Name of the class inside the ``detector_module`` to use.
   * - model
     - ``rf`` option: ``XGBoost``
     - Model to use for the detector
   * - checksum
     - Not given here
     - Checksum for the model file to ensure integrity
   * - base_url
     - https://heibox.uni-heidelberg.de/d/0d5cbcbe16cd46a58021/
     - Base URL for downloading the model if not present locally
   * - threshold
     - ``0.5``
     - Threshold for the detector's classification.
   * - vote_window_count
     - ``1`` if omitted
     - Number of recent model windows Domainator uses for each source IP and domain. The bundled config uses ``10``. A decision requires this many classified windows.
   * - vote_threshold
     - ``0.5``
     - The fraction of windows that vote for tunneling must exceed this value. Values range from ``0`` to ``1``. With ten windows and a threshold of ``0.5``, at least six windows must vote for tunneling.
   * - domain_expiration_hours
     - ``1``
     - Domainator only: discard source/domain windows that have been inactive for more than this many hours, measured using observed message timestamps rather than wall-clock time.
   * - expiry_check_interval_hours
     - ``1``
     - Domainator only: interval between stale-window checks, measured using observed message timestamps.
   * - produce_topics
     - ``(empty)``
     - (Optional) Comma-separated list of alerter topic suffixes to produce alerts to. If left empty, defaults to the ``generic`` alerter topic. Use ``send_to_alerter: false`` or ``produce_topics: []`` for intermediary detectors that should not produce to an alerter.
   * - next_detectors
     - ``(empty)``
     - (Optional) Comma-separated list of detector instance names that should receive this detector's suspicious output on detector-to-detector topics.
   * - send_to_alerter
     - ``true``
     - Set to ``false`` to disable the detector-to-alerter Kafka output while still allowing detector-to-detector forwarding.
   * - acceleration
     - See ``pipeline.acceleration``
     - Optional per-detector acceleration override.


``pipeline.alerting``
^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: ``alerting`` Parameters
   :header-rows: 1
   :widths: 30 20 50

   * - Parameter
     - Default Value
     - Description
   * - log_to_file
     - ``true``
     - Boolean flag to enable/disable logging of alerts to a local file.
   * - log_to_kafka
     - ``true``
     - Boolean flag to enable/disable forwarding of alerts to an external Kafka topic.
   * - log_file_path
     - ``"/opt/logs/alerts.txt"``
     - Local file path where alerts will be appended if ``log_to_file`` is enabled.
   * - log_rotation.enabled
     - ``true``
     - Enables rotation for the alert log file.
   * - log_rotation.retention_days
     - ``7``
     - Number of days to retain rotated alert log files.
   * - external_kafka_topic
     - ``"hamstring_alerts"``
     - Name of the external Kafka topic where alerts will be sent if ``log_to_kafka`` is enabled.
   * - plugins
     - ``[]``
     - List of custom alerter plugins to execute. Each plugin must specify ``name``, ``alerter_module_name``, and ``alerter_class_name``.

``pipeline.monitoring``
^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: ``monitoring`` Parameters
   :header-rows: 1
   :widths: 30 20 50

   * - Parameter
     - Default Value
     - Description
   * - clickhouse_connector.batch_size
     - ``50``
     - Number of monitoring rows written to ClickHouse in one batch.
   * - clickhouse_connector.batch_timeout
     - ``2.0``
     - Maximum time in seconds before a partial monitoring batch is written.
   * - clickhouse_connector.connect_timeout_seconds
     - ``10``
     - Timeout for one ClickHouse connection attempt. Reconnection continues after the monitoring consumer has left its Kafka group.
   * - clickhouse_connector.operation_timeout_seconds
     - ``30``
     - Timeout for one ClickHouse HTTP request. A failed insert is replayed from uncommitted Kafka offsets after dependency recovery.
   * - kafka_consumer.batch_size
     - ``500``
     - Maximum monitoring Kafka records fetched in one explicit sink batch.
   * - kafka_consumer.timeout_ms
     - ``2000``
     - Maximum time spent collecting a partial monitoring Kafka batch.

``pipeline.zeek``
^^^^^^^^^^^^^^^^^

To configure the Zeek sensors to ingest data, an entry in ther ``pipeline.zeek.sensors`` must be adapted or added.
Each of the configured sensores is meant to run on a different machine or network interface to collect data.
Each instance configured needs to be setup using the ``docker-compose.yaml``. The dictionary name needs to exactly correspond with the
name of the instance configured there.
Each sensore has the following configuration parameters:

.. list-table:: ``zeek`` Parameters
   :header-rows: 1
   :widths: 30 70

   * - Parameter
     - Description
   * - static_analysis
     - A bool to indicate whether or not a static analysis should be executed. If ``true``, the PCAPs from ``"data/test_pcaps"`` which are mounted to
       each Zeek instance are analyzed. If set to ``false``, a network analysis is executed on the configured network interfaces.
   * - protocols
     - List of lowercase names of protocols the Zeek sensor should be monitoring and sending in the Kafka Queues. Currently supported: ``"dns"`` and ``http``.
   * - interfaces
     - List of network interface names for a network analysis to monitor. As the Zeek containers run in ``host`` mode, all network interfaces of the node are automatically mounted and ready to be scraped.

Environment Configuration
.........................

The following parameters control the infrastructure of the software.

.. list-table:: ``environment`` Parameters
   :header-rows: 1
   :widths: 15 15 50

   * - Parameter
     - Default Value
     - Description
   * - kafka_brokers
     - ``hostname: kafka1, internal_port: 19092, external_port: 8097, node_ip: 127.0.0.1``, ``hostname: kafka2, internal_port: 19093, external_port: 8098, node_ip: 127.0.0.1``, ``hostname: kafka3, internal_port: 19094, external_port: 8099, node_ip: 127.0.0.1``
     - Kafka broker endpoints. Containers use ``hostname`` and ``internal_port`` on the Docker network;
       host-network clients use ``node_ip`` and ``external_port``.
   * - kafka_topics_prefix
     - Not given here
     - Kafka topic name prefixes given as strings. These prefix name are used to construct the actual topic names based on the instance name (e.g. a collector instance name) that produces for the given stage.
       (e.g. a prefilter instance name is added as suffix to the prefilter_to_inspector prefix for the inspector to know where to consume.)
   * - kafka_consumer.max_poll_interval_ms
     - ``1800000`` fallback; ``300000`` in the supplied ``config.yaml``
     - Maximum time in milliseconds between Kafka consumer polls before Kafka removes the consumer from its group. Increase this for long-running detector batches and keep batch processing comfortably below the interval. See :doc:`kafka_recovery` for automatic membership recovery, rebalance handling, and delivery guarantees.
   * - kafka_consumer.commit_retry_timeout_seconds
     - ``30``
     - Maximum time to retry transient offset-commit failures with one consumer generation. Membership errors trigger immediate resubscription instead. ``KAFKA_CONSUMER_COMMIT_RETRY_TIMEOUT_SECONDS`` is the final environment override.
   * - kafka_transaction_batch.size / timeout_ms
     - ``50`` / ``50`` in the supplied ``config.yaml``
     - Global Kafka consume/transaction batch defaults. ``size`` counts Kafka records and ``timeout_ms`` controls how long a consumer waits while collecting a batch.
   * - kafka_transaction_batch.stages
     - Detector ``size: 10``; alerter ``size: 25``
     - Per-consuming-stage overrides. Short names such as ``detector`` and fully-qualified names such as ``data_analysis.detector`` are supported.
   * - kafka_transaction_batch.topics
     - None by default
     - Per-topic overrides keyed by the complete consumed topic name. Exact-topic settings override stage settings, which override the global defaults. See :doc:`kafka_recovery` for examples and environment-variable precedence.
   * - kafka_producer.compression_type
     - ``zstd``
     - Compression codec used by HAMSTRING's Python Kafka producers. Zeek is an external producer and must be configured separately if its image supports compression settings.
   * - kafka_producer.transaction_api_timeout_seconds
     - ``30``
     - Timeout for one transactional producer initialization, commit, or abort call. A timeout causes coordinated producer and consumer recovery. ``KAFKA_TRANSACTION_API_TIMEOUT_SECONDS`` is the final environment override.
   * - kafka_producer.message_timeout_ms
     - ``60000``
     - Maximum delivery time for a transactional Kafka output record. ``KAFKA_PRODUCER_MESSAGE_TIMEOUT_MS`` is the final environment override.
   * - kafka_topics.replication_factor
     - ``3``
     - Replication factor used when creating new Kafka topics. At runtime this is capped to the number of configured Kafka brokers.
   * - kafka_topics.partitions
     - ``1``
     - Default partition count for topics without a stage or exact-topic override. The supplied storage-constrained profile uses one partition for monitoring topics.
   * - kafka_topics.config
     - See ``config.yaml``
     - Kafka-native creation settings inherited by every new topic, such as ``cleanup.policy``, ``retention.ms``, ``retention.bytes``, and ``segment.bytes``. Values are passed to Kafka when the topic is first created; existing topic settings are not altered.
   * - kafka_topics.auto_expand_partitions
     - ``true``
     - If enabled, existing HAMSTRING topics with fewer than the desired partition count are automatically expanded on consumer startup. Kafka does not support shrinking partition counts, so topics that are already larger are left unchanged.
   * - kafka_topics.stages
     - See ``config.yaml``
     - Per-pipeline-stage topic settings. Keys match ``environment.kafka_topics_prefix.pipeline`` keys. Each stage can set ``partitions``, ``replication_factor``, and a Kafka-native ``config`` mapping for topics whose names use that stage prefix.
   * - kafka_topics.topics
     - See ``config.yaml``
     - Exact per-topic settings for topics that are not represented by a pipeline prefix, for example external alert topics. The entry can set ``partitions``, ``replication_factor``, and a Kafka-native ``config`` mapping. Topics without a stage or exact entry use ``kafka_topics.partitions`` and the default replication factor/configuration.
   * - monitoring.clickhouse_server.hostname
     - ``clickhouse-server``
     - Hostname of the ClickHouse server. Used by Grafana.
   * - monitoring.clickhouse_server.http_port
     - ``8123``
     - HTTP port used by ClickHouse clients and the container readiness check.

Deployment Environment Variables
................................

The Docker Compose and Docker Swarm files expose the following environment variables. Values shown here
are the defaults used when no override is provided.

Service readiness
^^^^^^^^^^^^^^^^^

HAMSTRING application images use ``src.base.service_entrypoint`` as their container entrypoint. The
entrypoint waits for selected infrastructure before starting the module script.

.. list-table:: Readiness variables
   :header-rows: 1
   :widths: 30 25 45

   * - Variable
     - Default
     - Description
   * - ``HAMSTRING_WAIT_FOR``
     - unset
     - Comma-separated dependencies to wait for. Supported values are ``kafka`` and ``clickhouse``.
       Compose and Swarm set ``kafka`` for pipeline modules and ``kafka,clickhouse`` for the
       monitoring agent.
   * - ``HAMSTRING_WAIT_INITIAL_DELAY_SECONDS``
     - ``30``
     - Delay before dependency checks start.
   * - ``HAMSTRING_WAIT_TIMEOUT_SECONDS``
     - ``180``
     - Maximum wait time per dependency endpoint.
   * - ``HAMSTRING_WAIT_INTERVAL_SECONDS``
     - ``2``
     - Delay between readiness attempts.
   * - ``HAMSTRING_KAFKA_WAIT_ENDPOINTS``
     - from ``environment.kafka_brokers``
     - Optional comma-separated ``host:port`` list overriding the Kafka endpoints used by the
       readiness check.
   * - ``HAMSTRING_CLICKHOUSE_WAIT_ENDPOINT``
     - from ``environment.monitoring.clickhouse_server``
     - Optional ``host:port`` endpoint overriding the ClickHouse readiness check.

Application service variables
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: Application service variables
   :header-rows: 1
   :widths: 30 25 45

   * - Variable
     - Default
     - Description
   * - ``GROUP_ID``
     - service-specific
     - Kafka consumer group for the service. Compose and Swarm set service defaults such as
       ``log_storage``, ``log_collection``, ``log_filtering``, ``data_inspection``,
       ``data_analysis``, ``data_alerting``, and ``monitoring_agent``.
   * - ``MONITORING_AGENT_GROUP_ID``
     - ``monitoring_agent``
     - Swarm override for the monitoring agent ``GROUP_ID``.
   * - ``LOGSERVER_GROUP_ID``
     - ``log_storage``
     - Swarm override for the logserver ``GROUP_ID``.
   * - ``LOGCOLLECTOR_GROUP_ID``
     - ``log_collection``
     - Swarm override for the logcollector ``GROUP_ID``.
   * - ``PREFILTER_GROUP_ID``
     - ``log_filtering``
     - Swarm override for the prefilter ``GROUP_ID``.
   * - ``INSPECTOR_GROUP_ID``
     - ``data_inspection``
     - Swarm override for the inspector ``GROUP_ID``.
   * - ``DETECTOR_GROUP_ID``
     - ``data_analysis``
     - Swarm override for the detector ``GROUP_ID``.
   * - ``ALERTER_GROUP_ID``
     - ``data_alerting``
     - Swarm override for the alerter ``GROUP_ID``.
   * - ``NUMBER_OF_INSTANCES``
     - ``1``
     - Replica count hint used by Kafka topic creation. Set this to the Docker service replica count
       when scaling a consumer service.
   * - ``INSPECTOR_NUMBER_OF_INSTANCES``
     - ``1``
     - Swarm override for inspector ``NUMBER_OF_INSTANCES``.
   * - ``KAFKA_TOPIC_PARTITIONS``
     - from ``environment.kafka_topics.partitions`` (``1`` in the supplied configuration)
     - Default partition count requested for new HAMSTRING Kafka topics without a stage or exact override.
   * - ``KAFKA_TOPIC_REPLICATION_FACTOR``
     - from ``environment.kafka_topics.replication_factor``
     - Replication factor requested for new HAMSTRING Kafka topics. At runtime this is capped to the
       configured broker count.
   * - ``KAFKA_TOPIC_MIN_PARTITIONS``
     - ``1``
     - Runtime lower bound for topic partition creation and expansion.
   * - ``KAFKA_PRODUCER_COMPRESSION_TYPE``
     - from ``environment.kafka_producer.compression_type`` (``zstd`` in the supplied configuration)
     - Compression codec for HAMSTRING's Python Kafka producers.
   * - ``HAMSTRING_CONFIG_CHECKSUM``
     - current compose value
     - Optional deployment marker used to force Swarm service updates when ``config.yaml`` changes.
   * - ``NVIDIA_VISIBLE_DEVICES``
     - ``all``
     - GPU device selection for detector services that use GPU acceleration.
   * - ``NVIDIA_DRIVER_CAPABILITIES``
     - ``compute,utility``
     - NVIDIA runtime capabilities for GPU detector services.
   * - ``ZEEK_CONTAINER_NAME``
     - ``zeek``
     - Container name passed to the Zeek image.

Zeek recovery
^^^^^^^^^^^^^

Compose and Swarm pass these settings to the Zeek supervisor. Values must be
positive integers in seconds. The supervisor checks and restarts missing Zeek
processes even when Kafka's TCP ports remain reachable. A sustained Kafka outage
or a failed Zeek health check schedules a full worker recycle once Kafka has
been stable for the configured recovery period. Failed recycles are retried
after another stability period.

.. list-table:: Zeek recovery variables
   :header-rows: 1
   :widths: 40 15 45

   * - Variable
     - Default
     - Description
   * - ``HAMSTRING_ZEEK_KAFKA_WAIT_INTERVAL_SECONDS``
     - ``5``
     - Interval between broker readiness and live Zeek health checks.
   * - ``HAMSTRING_ZEEK_KAFKA_OUTAGE_THRESHOLD_SECONDS``
     - ``15``
     - Kafka outage duration that schedules a full worker recycle after recovery.
   * - ``HAMSTRING_ZEEK_KAFKA_RECOVERY_STABILITY_SECONDS``
     - ``30``
     - Kafka stability period before recycling workers or retrying a failed recycle.
   * - ``HAMSTRING_ZEEK_ZEEKCTL_TIMEOUT_SECONDS``
     - ``60``
     - Deadline for each ``zeekctl`` command, including shutdown.

These settings require a Zeek image containing the recovery supervisor changes.
The patched Kafka writer terminates Zeek on delivery or enqueue failures so the
supervisor can restart it. Recovery resumes capture; packets lost during an
outage are not buffered for replay.

Image variables
^^^^^^^^^^^^^^^

.. list-table:: Image variables
   :header-rows: 1
   :widths: 35 25 40

   * - Variable
     - Default
     - Description
   * - ``HAMSTRING_IMAGE_REGISTRY``
     - ``ghcr.io/astraos-de``
     - Registry used for HAMSTRING application images.
   * - ``HAMSTRING_MONITORING_IMAGE_TAG``
     - ``v2.2.0``
     - Tag for ``hamstring-monitoring``.
   * - ``HAMSTRING_LOGSERVER_IMAGE_TAG``
     - ``v2.2.0``
     - Tag for ``hamstring-logserver``.
   * - ``HAMSTRING_LOGCOLLECTOR_IMAGE_TAG``
     - ``v2.2.0``
     - Tag for ``hamstring-logcollector``.
   * - ``HAMSTRING_PREFILTER_IMAGE_TAG``
     - ``v2.2.0``
     - Tag for ``hamstring-prefilter``.
   * - ``HAMSTRING_INSPECTOR_IMAGE_TAG``
     - ``v2.2.0``
     - Tag for ``hamstring-inspector``.
   * - ``HAMSTRING_DETECTOR_IMAGE_TAG``
     - ``v2.2.0``
     - Tag for ``hamstring-detector``.
   * - ``HAMSTRING_ALERTER_IMAGE_TAG``
     - ``v2.2.0``
     - Tag for ``hamstring-alerter``.
   * - ``HAMSTRING_ZEEK_IMAGE_TAG``
     - ``2.0.1``
     - Tag for ``hamstring-zeek``.
   * - ``KAFKA_IMAGE_REPOSITORY``
     - ``confluentinc/cp-kafka``
     - Kafka image repository.
   * - ``KAFKA_IMAGE_TAG``
     - ``8.2.2``
     - Kafka image tag.
   * - ``CLICKHOUSE_IMAGE_REPOSITORY``
     - ``clickhouse/clickhouse-server``
     - ClickHouse image repository.
   * - ``CLICKHOUSE_IMAGE_TAG``
     - ``26.5-alpine``
     - ClickHouse image tag.
   * - ``GRAFANA_IMAGE_REPOSITORY``
     - ``grafana/grafana``
     - Grafana image repository.
   * - ``GRAFANA_IMAGE_TAG``
     - ``13.0.3-slim``
     - Grafana image tag.
   * - ``PROMETHEUS_IMAGE_REPOSITORY``
     - ``prom/prometheus``
     - Prometheus image repository.
   * - ``PROMETHEUS_IMAGE_TAG``
     - ``latest``
     - Prometheus image tag.
   * - ``KAFKA_EXPORTER_IMAGE_REPOSITORY``
     - ``danielqsj/kafka-exporter``
     - Kafka exporter image repository.
   * - ``KAFKA_EXPORTER_IMAGE_TAG``
     - ``latest``
     - Kafka exporter image tag.

Infrastructure variables
^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: Infrastructure variables
   :header-rows: 1
   :widths: 35 25 40

   * - Variable
     - Default
     - Description
   * - ``HOST_IP``
     - ``localhost``
     - Host advertised by Kafka for external listeners in Docker Compose.
   * - ``KAFKA_EXTERNAL_HOST``
     - ``localhost``
     - Host advertised by Kafka for external listeners in Docker Swarm.
   * - ``KAFKA1_EXTERNAL_PORT``
     - ``8097``
     - Published external port for Kafka broker 1.
   * - ``KAFKA2_EXTERNAL_PORT``
     - ``8098``
     - Published external port for Kafka broker 2.
   * - ``KAFKA3_EXTERNAL_PORT``
     - ``8099``
     - Published external port for Kafka broker 3.
   * - ``KAFKA_CLUSTER_ID``
     - ``MkU3OEVBNTcwNTJENDM2Qk``
     - Kafka KRaft cluster id.
   * - ``KAFKA_CONTROLLER_QUORUM_VOTERS``
     - ``1@kafka1:29093,2@kafka2:29093,3@kafka3:29093``
     - Kafka KRaft controller voter list.
   * - ``KAFKA_AUTO_CREATE_TOPICS_ENABLE``
     - ``false``
     - Kafka broker auto-topic-creation setting.
   * - ``KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR``
     - ``3``
     - Kafka transaction state topic replication factor.
   * - ``KAFKA_TRANSACTION_STATE_LOG_MIN_ISR``
     - ``2``
     - Kafka transaction state topic minimum in-sync replicas.
   * - ``KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR``
     - ``3``
     - Kafka offsets topic replication factor.
   * - ``KAFKA_LOG_RETENTION_HOURS``
     - ``1``
     - Kafka log retention in hours.
   * - ``KAFKA_LOG_RETENTION_BYTES``
     - ``67108864``
     - Kafka fallback retention size per partition replica.
   * - ``KAFKA_LOG_SEGMENT_BYTES``
     - ``16777216``
     - Kafka log segment size.
   * - ``KAFKA_LOG_SEGMENT_MS``
     - ``300000``
     - Maximum time before a Kafka segment is rolled.
   * - ``KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS``
     - ``60000``
     - Interval between Kafka retention eligibility scans.
   * - ``KAFKA_LOG_CLEANUP_POLICY``
     - ``delete``
     - Kafka log cleanup policy.
   * - ``KAFKA_LOG4J_LOGGERS``
     - Kafka controller defaults
     - Optional Kafka log category configuration for brokers 2 and 3.
   * - ``CLICKHOUSE_USER``
     - ``default``
     - ClickHouse user used by the server, Grafana, the monitoring agent, and the prefilter for DNS capture.
   * - ``CLICKHOUSE_PASSWORD``
     - ``hamstring``
     - ClickHouse password used by the server, Grafana, the monitoring agent, and the prefilter for DNS capture.
   * - ``CLICKHOUSE_HTTP_PORT``
     - ``8123``
     - Published ClickHouse HTTP port in Swarm.
   * - ``CLICKHOUSE_NATIVE_PORT``
     - ``9000``
     - Published ClickHouse native client port in Swarm.
   * - ``GRAFANA_PORT``
     - ``3000``
     - Published Grafana port in Swarm.
   * - ``GRAFANA_ADMIN_USER``
     - ``admin``
     - Grafana admin username.
   * - ``GRAFANA_ADMIN_PASSWORD``
     - ``admin``
     - Grafana admin password.
   * - ``GRAFANA_INSTALL_PLUGINS``
     - ``grafana-clickhouse-datasource``
     - Grafana plugins installed at startup.
   * - ``PROMETHEUS_PORT``
     - ``9088``
     - Published Prometheus port in Swarm.
   * - ``PROMETHEUS_CONFIG_FILE``
     - ``../../docker/prometheus/prometheus.yml``
     - Prometheus config file used for the Swarm config object.
   * - ``KAFKA_EXPORTER_PORT``
     - ``9308``
     - Published Kafka exporter port in Swarm.

Path and mount variables
^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table:: Path variables
   :header-rows: 1
   :widths: 35 25 40

   * - Variable
     - Default
     - Description
   * - ``HAMSTRING_ROOT``
     - ``../..``
     - Base path for Swarm bind mounts to ``config.yaml`` and provisioning files.
   * - ``LOGSERVER_INPUT_PATH``
     - ``docker/default_input``
     - Host file mounted to ``/opt/file.txt`` for the logserver. The exact relative default differs
       between Compose fragments and the Swarm file but resolves to ``docker/default_input`` from the
       repository.
   * - ``KAFKA1_DATA_SOURCE``, ``KAFKA2_DATA_SOURCE``, ``KAFKA3_DATA_SOURCE``
     - corresponding Kafka named volume
     - Swarm volume or host bind-mount source for each broker's ``/var/lib/kafka/data``. Use a dedicated filesystem path for hard disk isolation.
   * - ``CLICKHOUSE_DATA_SOURCE``
     - ``ch_data``
     - Swarm volume or host bind-mount source for ``/var/lib/clickhouse``.
   * - ``CLICKHOUSE_LOG_SOURCE``
     - ``ch_logs``
     - Swarm volume or host bind-mount source for ClickHouse file logs.
   * - ``ALERTER_LOGS_PATH``
     - ``/opt/logs`` in prod, ``../../../logs`` in dev
     - Host directory mounted to ``/opt/logs`` by Docker Compose. The Swarm stack uses a named volume
       instead.

Swarm scheduling variables
^^^^^^^^^^^^^^^^^^^^^^^^^^

All services default to ``node.platform.os == linux``. Stateful services can optionally be pinned by overriding their
constraints with ``node.hostname == <swarm-node-hostname>``. Verify broker distribution and local-volume ownership
after every deployment. The complete procedure is in :doc:`storage_operations`.

.. list-table:: Swarm placement and replica variables
   :header-rows: 1
   :widths: 35 25 40

   * - Variable
     - Default
     - Description
   * - ``KAFKA1_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for Kafka broker 1.
   * - ``KAFKA2_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for Kafka broker 2.
   * - ``KAFKA3_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for Kafka broker 3.
   * - ``CLICKHOUSE_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for ClickHouse.
   * - ``GRAFANA_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for Grafana.
   * - ``PROMETHEUS_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for Prometheus.
   * - ``KAFKA_EXPORTER_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for Kafka exporter.
   * - ``MONITORING_AGENT_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for the monitoring agent.
   * - ``LOGSERVER_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for the logserver.
   * - ``LOGCOLLECTOR_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for the logcollector.
   * - ``PREFILTER_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for the prefilter.
   * - ``INSPECTOR_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for the inspector.
   * - ``DETECTOR_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for the detector.
   * - ``ALERTER_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for the alerter.
   * - ``ZEEK_PLACEMENT_CONSTRAINT``
     - ``node.platform.os == linux``
     - Placement constraint for Zeek.
   * - ``PREFILTER_REPLICAS``
     - ``1``
     - Swarm replica count for the prefilter service.
   * - ``INSPECTOR_REPLICAS``
     - ``1``
     - Swarm replica count for the inspector service.
   * - ``DETECTOR_REPLICAS``
     - ``1``
     - Swarm replica count for the detector service.
   * - ``ALERTER_REPLICAS``
     - ``1``
     - Swarm replica count for the alerter service.
   * - ``ZEEK_REPLICAS``
     - ``1``
     - Swarm replica count for the Zeek service.
   * - ``INSPECTOR_CPU_LIMIT``
     - ``2``
     - Swarm CPU limit for the inspector.
   * - ``INSPECTOR_MEMORY_LIMIT``
     - ``512M``
     - Swarm memory limit for the inspector.
   * - ``INSPECTOR_CPU_RESERVATION``
     - ``1``
     - Swarm CPU reservation for the inspector.
   * - ``INSPECTOR_MEMORY_RESERVATION``
     - ``256M``
     - Swarm memory reservation for the inspector.
