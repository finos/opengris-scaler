@0xc2a14174aa42a12a;

using Cxx = import "/capnp/c++.capnp";
$Cxx.namespace("scaler::protocol");

using CommonType = import "common.capnp";
using Message = import "message.capnp";

struct ObjectRequestHeader {
    objectID @0: ObjectID; # 32 bytes
    payloadLength @1: UInt64; # 8 bytes
    requestID @2: UInt64; # 8 bytes
    requestType @3: ObjectRequestType; # 2 bytes
    traceContext @4: CommonType.TraceContext; # the requester's span, which a traced request's span nests under

    enum ObjectRequestType {
        # Set or override an object to the message's payload.
        # Overrides the object's content if it already exists
        # Always immediately answers with a setOK message.
        setObject @0;

        # Get an object's content.
        # If the object does not exist, delays the getOk response until the object is created.
        getObject @1;

        # Remove the object.
        deleteObject @2;

        # Creates the provided object ID by linking it to the content of the object ID provided in payload.
        # Overrides the object content if the new object ID already exists.
        # If the referenced object does not exist, delays the duplicateOK response until the original object is created.
        duplicateObjectID @3;

        # Request the server to give back internal information, result is returned as payload.
        # schema: a tuple of uint64_t, in order
        #   0 number of object IDs
        #   1 number of objects (hashes), so IDs minus what deduplication shares
        #   2 total actual object size in bytes
        #   3 number of requests waiting for an object that does not exist yet
        #   4 number of distinct objects those requests are waiting for
        #   5 seconds the oldest of those requests has waited
        # A reader takes the fields the payload actually carries and treats the rest as zero, so a server
        # that answers with fewer fields than the reader knows about stays readable.
        infoGetTotal @4;

        # Take the telemetry the server buffered to relay, as a TelemetryBatchList payload.
        # The first one makes a server without an OTLP endpoint of its own start recording telemetry.
        telemetryGet @5;
    }
}

struct ObjectID {
    field0 @0: UInt64;
    field1 @1: UInt64;
    field2 @2: UInt64;
    field3 @3: UInt64;
}

struct ObjectResponseHeader {
    objectID @0: ObjectID;
    payloadLength @1: UInt64;
    responseID @2: UInt64; # 8 bytes
    responseType @3: ObjectResponseType;

    enum ObjectResponseType {
        setOK @0;
        getOK @1;
        delOK @2;
        delNotExists @3;
        duplicateOK @4;
        infoGetTotalOK @5;
        telemetryGetOK @6;
    }
}

struct TelemetryBatchList {
    batches @0: List(Message.TelemetryBatch);
    relays @1: Bool; # false: the server exports by itself, or not at all, so the scheduler stops pulling
}
