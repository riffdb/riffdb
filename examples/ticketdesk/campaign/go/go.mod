module riffdb.dev/examples/campaign-worker

go 1.24

require (
	riffdb.dev/application v0.0.0
	riffdb.dev/endurance-history v0.0.0
	riffdb.dev/examples/orderdesk v0.0.0
	riffdb.dev/examples/ticketdesk v0.0.0
)

replace (
	riffdb.dev/application => ../../../../clients/go/runtime
	riffdb.dev/endurance-history => ../../../../tests/endurance_history/recorders/go
	riffdb.dev/examples/orderdesk => ../../../orderdesk
	riffdb.dev/examples/ticketdesk => ../..
)
