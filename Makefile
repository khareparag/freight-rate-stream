up:
	docker compose up -d --build
demo:
	docker compose run --rm producer python -m src.producer_sim --replay 2019-2022 --speed 200
test:
	pytest -q
down:
	docker compose down -v
