package com.example.reservation;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.util.FileSystemUtils;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.nio.file.*;
import java.util.HashSet;
import java.util.UUID;
import java.util.zip.ZipInputStream;

@RestController
@Profile("experiment")
class ExperimentUpload {
    private final Path root;
    private final ObjectMapper json;

    ExperimentUpload(@Value("${experiment.inbox:runs/received}") Path root, ObjectMapper json) {
        this.root = root;
        this.json = json;
    }

    @PutMapping(value = "/experiments/runs/{run}", consumes = "application/zip")
    ResponseEntity<Void> receive(@PathVariable UUID run, HttpServletRequest request) throws IOException {
        Files.createDirectories(root);
        Path stage = Files.createTempDirectory(root, ".incoming-");
        try {
            var names = new HashSet<String>();
            long total = 0;
            byte[] buffer = new byte[65536];
            try (var zip = new ZipInputStream(request.getInputStream())) {
                for (var entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                    String name = entry.getName();
                    if (!name.matches("manifest\\.json|client-samples\\.jsonl|worker-[0-9]{1,5}\\.jsonl")
                            || !names.add(name) || names.size() > 4098) throw invalid();
                    long length = 0;
                    try (var out = Files.newOutputStream(stage.resolve(name), StandardOpenOption.CREATE_NEW)) {
                        for (int n; (n = zip.read(buffer)) != -1;) {
                            total += n;
                            length += n;
                            if (total > (4L << 30) || (name.equals("manifest.json") && length > (1 << 20)))
                                throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE);
                            out.write(buffer, 0, n);
                        }
                    }
                }
            } catch (java.util.zip.ZipException | java.io.EOFException e) {
                throw invalid();
            }
            if (!names.contains("manifest.json") || !names.contains("client-samples.jsonl")) throw invalid();
            var manifest = json.readTree(stage.resolve("manifest.json").toFile());
            int workers = manifest.path("workers").asInt();
            if (!run.toString().equals(manifest.path("run").asText()) || !manifest.has("elapsedWithDrain")
                    || workers < 1 || workers != names.size() - 2) throw invalid();
            for (int i = 0; i < workers; i++) if (!names.contains("worker-" + i + ".jsonl")) throw invalid();
            synchronized (this) {
                String output = manifest.path("output").asText("").replace('\\', '/');
                String campaign = output.substring(output.lastIndexOf('/') + 1)
                        .replaceAll("[^a-zA-Z0-9_-]", "_");
                if (campaign.isBlank()) campaign = "standalone";
                String campaignId = manifest.path("campaign_id").asText("");
                if (!campaignId.isEmpty() && !campaignId.matches("[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
                    throw invalid();
                String group = campaign.substring(0, Math.min(100, campaign.length()));
                if (!campaignId.isEmpty()) group += "-" + campaignId.substring(0, 8);
                Path parent = root.resolve("campaigns").resolve(group);
                Path dest = destination(run, manifest.path("runName").asText(""), parent);
                if (Files.exists(dest)) {
                    for (String name : names) {
                        Path saved = dest.resolve(name);
                        if (!Files.isRegularFile(saved) || Files.mismatch(stage.resolve(name), saved) != -1)
                            throw new ResponseStatusException(HttpStatus.CONFLICT);
                    }
                    return ResponseEntity.noContent().build();
                }
                Files.move(stage, dest, StandardCopyOption.ATOMIC_MOVE);
                return ResponseEntity.status(HttpStatus.CREATED).build();
            }
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw invalid();
        } finally {
            FileSystemUtils.deleteRecursively(stage);
        }
    }

    private Path destination(UUID run, String label, Path parent) throws IOException {
        Path legacy = root.resolve(run.toString());
        if (Files.exists(legacy)) return legacy;
        if (!label.isEmpty() && !label.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}_[A-Za-z0-9-]{1,12}_run-[0-9]{3,12}"))
            throw invalid();
        String name = label.isEmpty() ? run.toString() : label;
        Files.createDirectories(parent);
        for (Path dir : java.util.List.of(root, parent)) {
            try (var folders = Files.newDirectoryStream(dir, name + "*")) {
                for (Path folder : folders) {
                    Path saved = folder.resolve("manifest.json");
                    if (Files.isRegularFile(saved) && run.toString().equals(json.readTree(saved.toFile()).path("run").asText()))
                        return folder;
                }
            }
        }
        Path dest = parent.resolve(name);
        for (int duplicate = 2; Files.exists(dest); duplicate++)
            dest = parent.resolve(name + "-" + duplicate);
        return dest;
    }

    private static ResponseStatusException invalid() {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid run archive");
    }
}
