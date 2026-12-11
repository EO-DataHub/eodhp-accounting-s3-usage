import logging
import uuid
from collections import defaultdict
from collections.abc import Generator, Iterable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Never

import pulsar
from eodhp_utils.aws.egress_classifier import AWSIPClassifier, EgressClass
from eodhp_utils.messagers import Messager
from eodhp_utils.pulsar.messages import (
    BillingEvent,
    BillingResourceConsumptionRateSample,
)
from opentelemetry import baggage, trace
from opentelemetry.context import attach, detach, get_current

from .metrics import (
    get_access_point_api_calls,
    get_access_point_data_transfer,
    get_prefix_storage_size,
    get_requester_pays_transfer,
)
from .sample_requests import (
    GenerateAccessBillingEventRequestMsg,
    GenerateRequesterPaysBillingEventRequestMsg,
    SampleStorageUseRequestMsg,
)

tracer = trace.get_tracer("s3-usage-sampler")

# Storage used by a workspace's object store, in GB.
STORAGE_SKU = "AWS-S3-STORAGE"


@contextmanager
def message_baggage(**values: str) -> Generator[None]:
    """
    Sets OpenTelemetry baggage for the Pulsar messages sent inside the block.

    Messager sends each message while process_msg is paused at its `yield`, and puts the current
    context, baggage included, in the message's properties. The services that receive the message
    add the baggage to their spans' attributes. So yield each message inside this block, with the
    workspace and SKU, to make the receiving services' logs show them.
    """
    context = get_current()
    for key, value in values.items():
        context = baggage.set_baggage(key, value, context=context)
    token = attach(context)
    try:
        yield
    finally:
        detach(token)


class S3StorageSamplerMessager(Messager[Iterator[SampleStorageUseRequestMsg], BillingResourceConsumptionRateSample]):
    """
    This generates resource consumption rate samples (storage space consumption samples) for
    workspace object stores.

    Historical samples cannot be generated - we can only sample usage right now.
    """

    def generate_storage_sample(
        self, workspace: str, storage_gb: float, sample_time: datetime
    ) -> Messager.PulsarMessageAction:
        sample_uuid = uuid.uuid5(uuid.NAMESPACE_DNS, f"{workspace}-{STORAGE_SKU}-{sample_time.isoformat()}")
        sample = BillingResourceConsumptionRateSample(
            uuid=str(sample_uuid),
            sample_time=sample_time.isoformat(),
            sku=STORAGE_SKU,
            user=None,
            workspace=workspace,
            rate=round(storage_gb, 6),
        )
        return Messager.PulsarMessageAction(payload=sample)

    def process_msg(self, msg: Iterator[SampleStorageUseRequestMsg]) -> Iterable[Messager.Action]:
        for request in msg:
            with message_baggage(workspace=request.workspace, sku=STORAGE_SKU):
                workspace = request.workspace
                bucket_name = request.bucket_name
                sample_time = datetime.now(UTC)
                storage_gb = get_prefix_storage_size(bucket_name, f"{workspace}/")

                logging.info(
                    "Sampled storage for %s at %s: %.6f GB",
                    workspace,
                    sample_time.isoformat(),
                    storage_gb,
                )

                yield self.generate_storage_sample(workspace, storage_gb, sample_time)

    def gen_empty_catalogue_message(self, msg: Iterator[SampleStorageUseRequestMsg]) -> Never:
        raise NotImplementedError()


class S3AccessBillingEventMessager(Messager[Iterator[GenerateAccessBillingEventRequestMsg], BillingEvent]):
    """
    This generates BillingEvents for the cost of API calls and data transfer from workspace
    object stores.

    This can generate events for any specified period in the past.
    """

    def __init__(self, producer: pulsar.Producer | None = None) -> None:
        super().__init__(producer=producer)

        self._aws_ip_classifier = AWSIPClassifier()

    def generate_billing_event(
        self, request: GenerateAccessBillingEventRequestMsg, sku: str, quantity: float
    ) -> Messager.PulsarMessageAction:
        event_uuid = uuid.uuid5(uuid.NAMESPACE_DNS, f"{request.workspace}-{sku}-{request.interval_start.isoformat()}")
        event = BillingEvent(
            uuid=str(event_uuid),
            event_start=request.interval_start.isoformat(),
            event_end=request.interval_end.isoformat(),
            sku=sku,
            user=None,
            workspace=request.workspace,
            quantity=round(quantity, 6),
        )
        return Messager.PulsarMessageAction(payload=event)

    def process_msg(self, msg: Iterator[GenerateAccessBillingEventRequestMsg]) -> Iterable[Messager.Action]:
        for request in msg:
            with message_baggage(workspace=request.workspace):
                sku_quantities: defaultdict[str, float] = defaultdict(lambda: 0)

                data_transfer_by_destination = get_access_point_data_transfer(
                    request.workspace, request.interval_start, request.interval_end
                )

                for destination, transferred in data_transfer_by_destination:
                    if destination is None or destination == "-":
                        # "-" is used as the remote IP when CloudFront accesses S3. We charge
                        # for data transfer from CloudFront separately so it's important we
                        # ignore these. It's not obvious in what other circumstances it might be
                        # "-"
                        #
                        # None has not been observed and is here to be defensive.
                        continue

                    logging.info("destination=%s, transferred=%s", destination, transferred)
                    egress_type = self._aws_ip_classifier.classify(destination)
                    sku = {
                        EgressClass.REGION: "AWS-S3-DATA-TRANSFER-OUT-REGION",
                        EgressClass.INTERREGION: "AWS-S3-DATA-TRANSFER-OUT-INTERREGION",
                        EgressClass.INTERNET: "AWS-S3-DATA-TRANSFER-OUT-INTERNET",
                    }[egress_type]

                    assert transferred is not None
                    sku_quantities[sku] += float(transferred)

                sku_quantities["AWS-S3-API-CALLS"] = get_access_point_api_calls(
                    request.workspace, request.interval_start, request.interval_end
                )

                logging.info(
                    "Generated billing quantities for %s over %s to %s: %s",
                    request.workspace,
                    request.interval_start,
                    request.interval_end,
                    dict(sku_quantities),
                )

                for sku, quantity in sku_quantities.items():
                    with message_baggage(sku=sku):
                        yield self.generate_billing_event(request, sku, quantity)

    def gen_empty_catalogue_message(self, msg: Iterator[GenerateAccessBillingEventRequestMsg]) -> Never:
        raise NotImplementedError()


# Data the Hub paid AWS to read from a requester-pays bucket for a workspace, in GB.
REQUESTER_PAYS_SKU = "REQUESTER-PAYS-DATA-TRANSFER"


class RequesterPaysBillingEventMessager(Messager[Iterator[GenerateRequesterPaysBillingEventRequestMsg], BillingEvent]):
    """
    This generates BillingEvents for workspace reads of requester-pays buckets through the
    data-objects service, from the data-access CloudTrail trail.

    This can generate events for any specified period in the past. Generating the same period
    again gives events with the same UUIDs, which the accounting service ignores.
    """

    def generate_billing_event(
        self, request: GenerateRequesterPaysBillingEventRequestMsg, workspace: str, quantity: float
    ) -> Messager.PulsarMessageAction:
        event_uuid = uuid.uuid5(
            uuid.NAMESPACE_DNS, f"{workspace}-{REQUESTER_PAYS_SKU}-{request.interval_start.isoformat()}"
        )
        event = BillingEvent(
            uuid=str(event_uuid),
            event_start=request.interval_start.isoformat(),
            event_end=request.interval_end.isoformat(),
            sku=REQUESTER_PAYS_SKU,
            user=None,
            workspace=workspace,
            quantity=round(quantity, 6),
        )
        return Messager.PulsarMessageAction(payload=event)

    def process_msg(self, msg: Iterator[GenerateRequesterPaysBillingEventRequestMsg]) -> Iterable[Messager.Action]:
        for request in msg:
            for workspace, transferred in get_requester_pays_transfer(request.interval_start, request.interval_end):
                # run_long_result_athena_query drops rows with nulls; this is for the type checker.
                assert workspace is not None
                assert transferred is not None

                with message_baggage(workspace=workspace, sku=REQUESTER_PAYS_SKU):
                    logging.info(
                        "Requester-pays transfer for %s over %s to %s: %s GB",
                        workspace,
                        request.interval_start,
                        request.interval_end,
                        transferred,
                    )
                    yield self.generate_billing_event(request, workspace, float(transferred))

    def gen_empty_catalogue_message(self, msg: Iterator[GenerateRequesterPaysBillingEventRequestMsg]) -> Never:
        raise NotImplementedError()
