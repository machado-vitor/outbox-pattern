DB    ?= outbox
TOPIC ?= order.events
KAFKA := docker exec outbox-kafka /opt/kafka/bin
PSQL  := docker exec -i outbox-postgres psql -U outbox -d $(DB) -v ON_ERROR_STOP=1
JAR   := target/outbox-pattern.jar

.DEFAULT_GOAL := help
CONNECT := http://localhost:8083

.PHONY: help up down reset logs ps psql migrate topic build test run load outbox tables consume \
        connector connector-status connector-rm run-cdc

help:          ## list every target
	@grep -hE '^[a-z-]+:.*?##' $(MAKEFILE_LIST) | sed 's/:.*##/\t/' | expand -t16

## --- infrastructure -------------------------------------------------------

up:            ## start postgres + kafka + kafka-ui, then create the topic
	docker compose up -d --wait
	@$(MAKE) topic

down:          ## stop everything, keep the data
	docker compose down

reset:         ## stop everything AND wipe the data
	docker compose down -v

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

migrate:       ## apply ./migrations/*.sql in order
	@for f in migrations/*.sql; do echo "--> $$f"; $(PSQL) < $$f; done

topic:         ## create order.events with 3 partitions
	@$(KAFKA)/kafka-topics.sh --bootstrap-server localhost:19092 \
		--create --if-not-exists --topic $(TOPIC) --partitions 3 --replication-factor 1

## --- the application ------------------------------------------------------

build:         ## package the jar (skips tests -- run make test for those)
	mvn -q -B package -DskipTests

test:          ## run the integration tests (starts its own postgres + kafka)
	mvn -B test

run:           ## run api + relay + consumer  (make run RELAY=false to stop the relay)
	java -jar $(JAR) --outbox.relay.enabled=$(or $(RELAY),true)

run-cdc:       ## run api + consumer with the relay off -- debezium publishes instead
	java -jar $(JAR) --outbox.relay.enabled=false

## --- change data capture (debezium) ---------------------------------------

connector:     ## register the debezium outbox connector (idempotent)
	@jq .config connect/outbox-connector.json | curl -sf -XPUT $(CONNECT)/connectors/outbox-connector/config \
	  -H 'content-type: application/json' --data-binary @- > /dev/null
	@echo "outbox-connector registered"

connector-status: ## connector and task state
	@curl -sf $(CONNECT)/connectors/outbox-connector/status | jq .

connector-rm:  ## delete the connector (the replication slot survives)
	@curl -sf -XDELETE $(CONNECT)/connectors/outbox-connector && echo "deleted"

psql:          ## interactive shell on postgres
	docker exec -it outbox-postgres psql -U outbox -d $(DB)

## --- watching it work -----------------------------------------------------

load:          ## make load N=50 C=8 -- create N orders concurrently
	@seq 1 $(or $(N),20) | xargs -P $(or $(C),8) -I{} \
	  curl -sf -o /dev/null -XPOST localhost:8081/orders -H 'content-type: application/json' \
	    -d '{"customer_id":"cust-{}","amount_cents":1000}'
	@echo "created $(or $(N),20) orders"

outbox:        ## unpublished count and the age of the oldest unpublished event
	@$(PSQL) -c "SELECT count(*) FILTER (WHERE published_at IS NULL) AS unpublished, \
	    count(*) FILTER (WHERE published_at IS NOT NULL) AS published, \
	    coalesce(max(extract(epoch FROM now() - occurred_at)) \
	      FILTER (WHERE published_at IS NULL), 0)::int AS oldest_unpublished_s \
	  FROM outbox;"

tables:        ## row counts on both sides of the topic -- they should match
	@$(PSQL) -c "SELECT (SELECT count(*) FROM orders) AS orders, \
	    (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS unpublished, \
	    (SELECT count(*) FROM order_projection) AS projected;"

consume:       ## tail the topic from the beginning
	$(KAFKA)/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic $(TOPIC) \
		--from-beginning --formatter-property print.key=true --formatter-property print.headers=true
