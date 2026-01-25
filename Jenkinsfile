pipeline {
    agent any

    tools {
        // Assuming a JDK installation named 'jdk-25' is configured in Jenkins Global Tool Configuration
        // If using Docker, you could use: agent { docker { image 'eclipse-temurin:25' } }
        jdk 'jdk-25' 
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
            }
        }
        
        stage('Set up Maven') {
            steps {
                sh 'chmod +x mvnw'
            }
        }

        stage('Build with maven') {
            steps {
                sh './mvnw -B package --file pom.xml'
            }
        }

        stage('Run tests') {
            steps {
                sh './mvnw test'
            }
        }
    }
}
