"""Optional diagnostic A-profile. Build offline, then run with legacy.py arguments.

Never use its SHA or elapsed time as the unmodified A baseline. Durations overlap
across coroutines and nested timers. Kafka value bytes exclude keys, framing and TLS.
"""
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import legacy

OUT = legacy.ROOT / ".local/legacy-profile"
JAR = OUT / "diagnostic.jar"
INFO = OUT / "diagnostic.json"

PROBE = r'''
package franzfer.probe

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder

object Diagnostic {
    class Counter {
        val calls = LongAdder()
        val ns = LongAdder()
        val bytes = LongAdder()
    }
    private val counters = ConcurrentHashMap<String, Counter>()

    init {
        Runtime.getRuntime().addShutdownHook(Thread {
            counters.forEach { (name, c) ->
                println("FRANZFER_PHASE $name ${c.calls.sum()} ${c.ns.sum()} ${c.bytes.sum()}")
            }
        })
    }

    fun record(stage: String, start: Long, bytes: Int = 0) {
        val elapsed = System.nanoTime() - start
        val c = counters.computeIfAbsent(stage) { Counter() }
        c.calls.increment()
        c.ns.add(elapsed)
        c.bytes.add(bytes.toLong())
    }

    inline fun <T> timed(stage: String, file: String, block: () -> T): T {
        if (file == "warmup.enc") return block()
        val start = System.nanoTime()
        return try { block() } finally { record(stage, start) }
    }

    inline fun <T> measured(stage: String, block: () -> T, size: (T) -> Int?): T {
        val start = System.nanoTime()
        val value = block()
        val bytes = size(value)
        if (bytes != null) record(stage, start, bytes)
        return value
    }
}
'''


def patch(path, replacements):
    s = path.read_text(encoding="utf-8")
    for expr, replacement in replacements.items():
        if s.count(expr) != 1:
            raise ValueError(f"unrecognized source in {path.name}: {expr}")
        s = s.replace(expr, replacement)
    path.write_text(s, encoding="utf-8")


def timed(name, expr, file="file.name"):
    return {expr: f'franzfer.probe.Diagnostic.timed("{name}", {file}) {{ {expr} }}'}


def measured(name, expr, size, file="file.name"):
    result = "<Int>" if name in ("write", "read") else ""
    return {expr: f'franzfer.probe.Diagnostic.measured{result}("{name}", {{ {expr} }}) '
                  f'{{ value -> if ({file} == "warmup.enc") null else {size} }}'}


def instrument(root):
    kotlin = root / "src/main/kotlin"
    candidates = list(kotlin.glob("**/core/filehandling/impl/FileSendingServiceImpl.kt"))
    if len(candidates) != 1:
        raise ValueError("expected exactly one JVM file sender implementation")
    impl = candidates[0].parent
    core = impl.parent.parent
    (kotlin / "Diagnostic.kt").write_text(PROBE, encoding="utf-8")
    patch(impl / "FileSendingServiceImpl.kt", {
        **timed("check_ready", "checkFileForReadyToSend(file)"),
        **timed("send_file", "send(file)"),
        **timed("producer_open", "kafkaProducerService.get()"),
        **timed("producer_send", "producer.send(ProducerRecord(kafkaProducerService.getKafkaTopicName(), kafkaMsg))"),
        **timed("wait_ack", "futureRecordMetadata.wait()"),
        **timed("producer_close", "producer.close()"),
    })
    patch(impl / "FileServiceImpl.kt", {
        **measured("read", "bufferedInputStream.read(buffer, 0, bufferSize)", "value"),
        **measured("base64_encode", "Base64.getEncoder().encodeToString(buffer)", "value.length"),
        **measured("base64_decode", "Base64.getDecoder().decode(it.msgText)", "value.size", "it.fileName"),
        **measured("write", "fileChannel.write(ByteBuffer.wrap(data), offset)", "value", "kafkaMessages.first().fileName"),
        **timed("archive_copy", "file.copyTo(targetFile)"),
    })
    patch(core / "kafka/model/KafkaMessages.kt", {
        **measured("json_encode", "JsonMapper.writeValueAsBytes(data)", "value.size", "data.fileName"),
        **measured("json_decode", "JsonMapper.readValue(data, KafkaMessages::class.java)", "data.size", "value.fileName"),
    })
    poll = "clientConsumer.poll(kafkaConsumerService.getTimeoutPool())"
    patch(impl / "FileReceivingServiceImpl.kt", {
        poll: f'franzfer.probe.Diagnostic.measured("poll_nonempty", {{ {poll} }}) '
              '{ rows -> if (rows.any { it.value().fileName != "warmup.enc" }) 0 else null }',
        **timed("assemble", "saveMessageFile(tmpFile, msgs)", "fileName"),
        **timed("output_copy", "tmp.copyTo(out, overwrite = overrideFiles)", "props.fileName"),
        **timed("commit_async_call", "clientConsumer.commitAsync()", "records.first().value().fileName"),
    })


def build():
    OUT.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        root = Path(tmp)
        shutil.copytree(legacy.LOCAL / "src", root / "src")
        for f in ("settings.gradle", "build.gradle", "gradle.properties"):
            shutil.copyfile(legacy.LOCAL / f, root / f)
        source = hashlib.sha256()
        for f in sorted(root.rglob("*")):
            if f.is_file():
                source.update(f.relative_to(root).as_posix().encode() + b"\0")
                source.update(hashlib.sha256(f.read_bytes()).digest())
        instrument(root)
        command = ["docker", "run", "--rm", "--network", "none", "-v",
                   "franzfer-legacy-gradle:/home/gradle/.gradle", "-v", f"{root}:/project",
                   "-w", "/tmp/profile", legacy.JVM, "sh", "-ec",
                   'cp -R /project/. . && gradle "$@" && cp build/libs/*-all.jar /project/', "gradle",
                   "--offline", "--no-daemon",
                   "--max-workers=2", "--console=plain", "-PartifactVersion=1.0.0-local",
                   "-Pkotlin.compiler.execution.strategy=in-process", "shadowJar"]
        with (OUT / "build.log").open("wb") as log:
            subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT)
        shutil.copyfile(root / legacy.JAR.name, JAR)
        data = dict(binary_sha256=legacy.digest(JAR)[1], source_tree_sha256=source.hexdigest(),
                    patcher_sha256=legacy.digest(Path(__file__))[1], image=legacy.JVM)
        INFO.write_text(json.dumps(data) + "\n")
        print(INFO.read_text())


def collect(run, ids):
    subprocess.run(["docker", "stop", "-t", "8", *ids], check=True, stdout=subprocess.DEVNULL)
    phases = {}
    for role, container in zip(legacy.ROLES, ids):
        logs = subprocess.check_output(["docker", "logs", container], stderr=subprocess.DEVNULL)
        phases[role] = {
            name.decode(): dict(calls=int(c), total_ns=int(ns), bytes=int(b))
            for name, c, ns, b in re.findall(rb"(?m)^FRANZFER_PHASE ([a-z0-9_]+) (\d+) (\d+) (\d+)\r?$", logs)
        }
    path = legacy.LOCAL / run
    report = json.loads((path / "summary.json").read_text())
    report.update(variant="A-profile", phases=phases, build=json.loads(INFO.read_text()))
    (path / "profile.json").write_text(json.dumps(report, sort_keys=True) + "\n")
    print(path / "profile.json", flush=True)
    if not all(phases.get(role) for role in legacy.ROLES):
        raise RuntimeError("Missing JVM metrics, see profile.json")


if __name__ == "__main__":
    if sys.argv[1:] == ["build"]:
        build()
    elif sys.argv[1:2] == ["run"]:
        del sys.argv[1]
        info = json.loads(INFO.read_text())
        if legacy.digest(Path(__file__))[1] != info["patcher_sha256"]:
            raise ValueError("Rebuild after editing diagnostic probe")
        legacy.JAR, legacy.SHA = JAR, info["binary_sha256"]
        sys.exit(legacy.main(before_remove=collect))
    else:
        sys.exit("legacy_profile.py build | run [legacy.py options]")
