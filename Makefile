.PHONY: topic create-topic produce list-topics help

# Запуск consumer (читатель)
topic:
	@read -p "Введите имя топика: " TOPIC; \
	go run kafka.go consumer localhost:9092 my-group $$TOPIC

# Создание топика
create-topic:
	@read -p "Введите имя топика: " TOPIC; \
	docker exec -it kafka-kafka-1 kafka-topics --create \
	  --topic $$TOPIC \
	  --bootstrap-server localhost:9092 \
	  --partitions 1 \
	  --replication-factor 1

# Запуск producer (отправитель)
produce:
	@read -p "Введите имя топика: " TOPIC; \
	go run kafka.go producer localhost:9092 $$TOPIC

# Показать все топики
list-topics:
	@echo "📋 Список топиков:"
	docker exec -it kafka-kafka-1 kafka-topics --list --bootstrap-server localhost:9092

# Удалить топик
delete-topic:
	@read -p "Введите имя топика для удаления: " TOPIC; \
	read -p "Вы уверены? (y/n): " CONFIRM; \
	if [ "$$CONFIRM" = "y" ]; then \
		docker exec -it kafka-kafka-1 kafka-topics --delete \
		  --topic $$TOPIC \
		  --bootstrap-server localhost:9092; \
		echo "✅ Топик $$TOPIC удален"; \
	else \
		echo "❌ Отменено"; \
	fi

# Помощь
help:
	@echo "📚 Доступные команды:"
	@echo "  make create-topic   - Создать новый топик"
	@echo "  make topic          - Запустить consumer (читать сообщения)"
	@echo "  make produce        - Запустить producer (отправить сообщение)"
	@echo "  make list-topics    - Показать все топики"
	@echo "  make delete-topic   - Удалить топик"