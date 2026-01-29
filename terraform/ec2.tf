# EC2 Instance for Kafka (Docker-based)

#------------------------------------------------------------------------------
# Get Latest Amazon Linux 2023 AMI
#------------------------------------------------------------------------------
data "aws_ami" "amazon_linux_2023" {
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-*-x86_64"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

#------------------------------------------------------------------------------
# Key Pair (Optional - for SSH access)
#------------------------------------------------------------------------------
resource "aws_key_pair" "kafka" {
  count      = var.kafka_key_pair_public_key != "" ? 1 : 0
  key_name   = "${var.project_name}-kafka-key"
  public_key = var.kafka_key_pair_public_key
}

#------------------------------------------------------------------------------
# EC2 Instance for Kafka
#------------------------------------------------------------------------------
resource "aws_instance" "kafka" {
  ami                    = data.aws_ami.amazon_linux_2023.id
  instance_type          = var.kafka_instance_type
  subnet_id              = aws_subnet.public[0].id
  vpc_security_group_ids = [aws_security_group.kafka.id]
  iam_instance_profile   = aws_iam_instance_profile.kafka_ec2_profile.name
  key_name               = var.kafka_key_pair_public_key != "" ? aws_key_pair.kafka[0].key_name : null

  root_block_device {
    volume_type           = "gp3"
    volume_size           = 20
    delete_on_termination = true
    encrypted             = true
  }

  user_data = base64encode(<<-EOF
    #!/bin/bash
    set -e

    # Update system
    dnf update -y

    # Install Docker
    dnf install -y docker
    systemctl enable docker
    systemctl start docker

    # Add ec2-user to docker group
    usermod -aG docker ec2-user

    # Install Docker Compose
    curl -L "https://github.com/docker/compose/releases/latest/download/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose
    chmod +x /usr/local/bin/docker-compose

    # Create swap file (for t2.micro memory constraints)
    dd if=/dev/zero of=/swapfile bs=128M count=16
    chmod 600 /swapfile
    mkswap /swapfile
    swapon /swapfile
    echo '/swapfile swap swap defaults 0 0' >> /etc/fstab

    # Create Kafka directory
    mkdir -p /home/ec2-user/kafka
    cd /home/ec2-user/kafka

    # Create docker-compose.yml
    cat > docker-compose.yml << 'COMPOSE'
    version: '3.8'
    services:
      zookeeper:
        image: confluentinc/cp-zookeeper:7.5.0
        hostname: zookeeper
        container_name: zookeeper
        ports:
          - "2181:2181"
        environment:
          ZOOKEEPER_CLIENT_PORT: 2181
          ZOOKEEPER_TICK_TIME: 2000
          KAFKA_HEAP_OPTS: "-Xmx256M -Xms256M"
        restart: unless-stopped

      kafka:
        image: confluentinc/cp-kafka:7.5.0
        hostname: kafka
        container_name: kafka
        depends_on:
          - zookeeper
        ports:
          - "9092:9092"
          - "9093:9093"
        environment:
          KAFKA_BROKER_ID: 1
          KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
          KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
          KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://${KAFKA_EXTERNAL_HOST:-localhost}:9093
          KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
          KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
          KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
          KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
          KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false'
          KAFKA_HEAP_OPTS: "-Xmx512M -Xms512M"
          KAFKA_LOG_RETENTION_HOURS: 24
          KAFKA_LOG_SEGMENT_BYTES: 104857600
          KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS: 300000
        restart: unless-stopped

      kafka-ui:
        image: provectuslabs/kafka-ui:latest
        container_name: kafka-ui
        depends_on:
          - kafka
        ports:
          - "8080:8080"
        environment:
          KAFKA_CLUSTERS_0_NAME: cement-plant-cluster
          KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
          KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
          JAVA_OPTS: "-Xmx128M"
        restart: unless-stopped
    COMPOSE

    # Create topic creation script
    cat > create_topics.sh << 'TOPICS'
    #!/bin/bash
    KAFKA_CONTAINER="kafka"

    # Wait for Kafka to be ready
    echo "Waiting for Kafka to be ready..."
    sleep 30

    # Create topics with appropriate partitions
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 6 --topic cement.sensors.readings
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 3 --topic cement.sensors.kiln
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 3 --topic cement.sensors.crusher
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 3 --topic cement.sensors.conveyor
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 3 --topic cement.sensors.mill
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 2 --topic cement.quality.rawmaterial
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 2 --topic cement.quality.clinker
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 2 --topic cement.quality.cement
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 2 --topic cement.production.batch
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic cement.alerts
    docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic cement.dlq

    echo "Topics created successfully!"
    docker exec $KAFKA_CONTAINER kafka-topics --list --bootstrap-server localhost:9092
    TOPICS

    chmod +x create_topics.sh

    # Set ownership
    chown -R ec2-user:ec2-user /home/ec2-user/kafka

    # Get instance public IP and set environment variable
    TOKEN=$(curl -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 21600")
    PUBLIC_IP=$(curl -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/public-ipv4)
    echo "export KAFKA_EXTERNAL_HOST=$PUBLIC_IP" >> /home/ec2-user/.bashrc
    export KAFKA_EXTERNAL_HOST=$PUBLIC_IP

    # Start Kafka cluster
    cd /home/ec2-user/kafka
    docker-compose up -d

    # Wait and create topics
    sleep 45
    ./create_topics.sh

    # Log completion
    echo "Kafka setup completed at $(date)" >> /var/log/kafka-setup.log
    EOF
  )

  tags = {
    Name = "${var.project_name}-kafka"
  }

  lifecycle {
    ignore_changes = [ami]
  }
}

#------------------------------------------------------------------------------
# Elastic IP for Kafka (stable endpoint)
#------------------------------------------------------------------------------
resource "aws_eip" "kafka" {
  count    = var.assign_elastic_ip ? 1 : 0
  instance = aws_instance.kafka.id
  domain   = "vpc"

  tags = {
    Name = "${var.project_name}-kafka-eip"
  }
}

#------------------------------------------------------------------------------
# CloudWatch Alarms for EC2
#------------------------------------------------------------------------------
resource "aws_cloudwatch_metric_alarm" "kafka_cpu" {
  alarm_name          = "${var.project_name}-kafka-cpu-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "CPUUtilization"
  namespace           = "AWS/EC2"
  period              = 300
  statistic           = "Average"
  threshold           = 80
  alarm_description   = "Kafka EC2 CPU utilization is high"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]

  dimensions = {
    InstanceId = aws_instance.kafka.id
  }
}

resource "aws_cloudwatch_metric_alarm" "kafka_status_check" {
  alarm_name          = "${var.project_name}-kafka-status-check"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "StatusCheckFailed"
  namespace           = "AWS/EC2"
  period              = 60
  statistic           = "Maximum"
  threshold           = 0
  alarm_description   = "Kafka EC2 status check failed"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]

  dimensions = {
    InstanceId = aws_instance.kafka.id
  }
}
