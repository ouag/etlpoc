package com.ouag.batch.etlpoc.domain;

import jakarta.persistence.*;
import lombok.Data;

@Entity
@Table(name = "rejects")
@Data
public class Reject {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Column(name = "line_text", length = 4000)
    private String lineText;
    @Column(name = "cause", length = 2000)
    private String cause;

    public Reject(String lineText, String cause) {
        this.lineText = lineText;
        this.cause = cause;
    }
}
