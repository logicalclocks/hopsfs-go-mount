// PR tests of hopsfs-go-mount, FUSE included, against a real HopsFS: RonDB,
// the HopsFS schema and hopsfs-standalone, brought up by hopsfs-standalone's
// ci/hopsfs-ci.sh on the agent hops-enterprise's test pipeline uses. The suite
// runs twice: with the blocks on the DataNode's disk, then in S3 (MinIO) with
// async upload, followed by a check that the blocks really took the async
// path. GitHub starts this job through hopsfs-standalone's ci/jenkins-run.sh
// from .github/workflows/tests.yml and shows its result on the PR; the job and
// the runner are set up as hopsfs-standalone's ci/RUNNER.md describes.
pipeline {
    agent {
        node {
            label 'local'
        }
    }
    options {
        // One build at a time, so this job's fixed mysqld port and container
        // names never collide.
        disableConcurrentBuilds()
        timeout(time: 120, unit: 'MINUTES')
    }
    parameters {
        string(name: 'sha1', defaultValue: 'master', description: '''Required. What to build; pull request runs fill it in. Examples:
master: the latest commit on master.
origin/pr-merge/171: pull request 171 merged into master, what the pull request check builds.
origin/pr/171: the last commit of pull request 171, not merged.
b7250caac50837e8b4e79bede7964f255c035250: one exact commit (full hash), which must be on master or in a pull request.''')
        string(name: 'PR_NUMBER', defaultValue: '', description: '''Optional. Only a label on the build: the pull request the run is for. Example: 171. Leave empty when building by hand.''')
    }
    environment {
        STANDALONE_REPO = 'https://github.com/logicalclocks/hopsfs-standalone.git'
        STANDALONE_BRANCH = 'main'
        STANDALONE_DIR = "${WORKSPACE}@hopsfs-standalone"
        // The mount builds against client master through a go.work (ci/tests.sh)
        // until go.mod pins a client release with the APIs it calls.
        CLIENT_REPO = 'https://github.com/logicalclocks/hopsfs-go-client.git'
        CLIENT_BRANCH = 'master'
        HOPSFS_CI = "${WORKSPACE}@hopsfs-standalone/ci/hopsfs-ci.sh"
        HOPSFS_CI_SUFFIX = "ci_${env.JOB_BASE_NAME.replaceAll('[^a-zA-Z0-9]', '').toLowerCase()}"
        HOPSFS_CI_MYSQL_PORT = '19406'
        HOPSFS_CI_WORK = "${WORKSPACE}@hopsfs-ci"
        HOPSFS_CI_LOGS = "${WORKSPACE}/ci-logs"
        HOPSFS_CI_MAVEN_SETTINGS = credentials('HOPS_MAVEN_SETTINGS_FILE')
    }
    stages {
        stage('checkout hopsfs-standalone and hopsfs-go-client') {
            steps {
                dir("${STANDALONE_DIR}") {
                    git url: "${STANDALONE_REPO}", branch: "${STANDALONE_BRANCH}"
                }
                dir('hopsfs-go-client') {
                    git url: "${CLIENT_REPO}", branch: "${CLIENT_BRANCH}"
                }
            }
        }
        stage('clean') {
            steps {
                sh '"$HOPSFS_CI" clean'
            }
        }
        stage('rondb') {
            steps {
                sh '"$HOPSFS_CI" rondb'
            }
        }
        stage('build hopsfs-standalone') {
            steps {
                sh '"$HOPSFS_CI" build'
            }
        }
        stage('schema') {
            steps {
                sshagent(['id_rsa']) {
                    sh '"$HOPSFS_CI" schema'
                }
            }
        }
        stage('start hopsfs') {
            steps {
                sh '"$HOPSFS_CI" start'
            }
        }
        stage('test on DataNode disks') {
            steps {
                // A failure here still lets the S3 run report; an abort or
                // timeout still ends the build.
                catchError(buildResult: 'FAILURE', stageResult: 'FAILURE', catchInterruptions: false) {
                    sh '"$HOPSFS_CI" test --fuse golang:1.26-bookworm ci/tests.sh'
                }
            }
        }
        stage('start hopsfs on S3, async upload') {
            steps {
                sh '"$HOPSFS_CI" stop'
                sh '"$HOPSFS_CI" start --s3'
            }
        }
        stage('test on S3, async upload') {
            steps {
                sh '"$HOPSFS_CI" test --fuse golang:1.26-bookworm ci/tests.sh'
            }
        }
        stage('check S3 uploads') {
            steps {
                sh '"$HOPSFS_CI" check-s3'
            }
        }
    }
    post {
        always {
            // down also aborts a FUSE mount the test container left hanging.
            sh '"$HOPSFS_CI" down'
            archiveArtifacts(artifacts: 'ci-logs/**', allowEmptyArchive: true, fingerprint: false)
        }
    }
}
