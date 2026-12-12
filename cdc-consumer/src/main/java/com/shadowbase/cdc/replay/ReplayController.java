package com.shadowbase.cdc.replay;

import com.shadowbase.cdc.replay.dto.ReplayRequest;
import com.shadowbase.cdc.replay.dto.ReplayResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/sandboxes")
public class ReplayController {

    private final StreamReplayer streamReplayer;
    
    private final KafkaReplayLoop replayLoop;

    public ReplayController(StreamReplayer streamReplayer, KafkaReplayLoop replayLoop) 
    {
    	this.streamReplayer = streamReplayer;
    	this.replayLoop = replayLoop;
    }
    
    @PostMapping("/{sandboxId}/replay")
    public ResponseEntity<ReplayResponse> handleReplay(
            @PathVariable String sandboxId,
            @RequestBody ReplayRequest request) {

        // Call your replay logic using the provided credentials or request data and return the response
        return ResponseEntity.ok(new ReplayResponse(sandboxId, "RUNNING"));    
    }
    @PostMapping("/{sandboxId}/stop")
    public ResponseEntity<String> stopReplay(@PathVariable String sandboxId) {
        // Assuming you have a reference or manager for the active loop
        replayLoop.stop();
        return ResponseEntity.ok("Replay stopped for sandbox: " + sandboxId);
    } 
}
