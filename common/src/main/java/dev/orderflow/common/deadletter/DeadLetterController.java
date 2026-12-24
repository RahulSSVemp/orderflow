package dev.orderflow.common.deadletter;

import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** For operators. Every service has these endpoints for the messages it failed to handle. */
@RestController
@RequestMapping("/dead-letters")
public class DeadLetterController {

    private final DeadLetterService deadLetters;

    public DeadLetterController(DeadLetterService deadLetters) {
        this.deadLetters = deadLetters;
    }

    @GetMapping
    public List<DeadLetter> list() {
        return deadLetters.findLatest();
    }

    @PostMapping("/{id}/replay")
    public ResponseEntity<ProblemDetail> replay(@PathVariable long id) {
        if (deadLetters.replay(id)) {
            return ResponseEntity.accepted().build();
        }
        return ResponseEntity.of(ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT,
                "Dead letter " + id + " does not exist or was already replayed")).build();
    }
}
