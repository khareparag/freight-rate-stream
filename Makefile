up:
	docker compose up -d --build

demo:
	docker compose run --rm producer

demo-quiet:
	docker compose run --rm producer python -m src.producer_sim --replay 2015-2018 --speed 200

test:
	docker compose run --rm --no-deps consumer pytest -q

measure:
	docker compose stop consumer
	docker compose run --rm --no-deps consumer python -m scripts.measure
	docker compose start consumer

logs:
	docker compose logs -f --tail=100 consumer receiver

reset:
	docker compose down -v

down:
	docker compose down
