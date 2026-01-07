cd C:\kafka
bin\windows\kafka-topics.bat --create ^
  --topic user_events ^
  --bootstrap-server localhost:9092 ^
  --partitions 3 ^
  --replication-factor 1
