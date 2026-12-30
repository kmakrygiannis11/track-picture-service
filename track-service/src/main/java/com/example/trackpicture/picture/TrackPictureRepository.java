package com.example.trackpicture.picture;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface TrackPictureRepository extends JpaRepository<TrackPicture, Long> {

    Optional<TrackPicture> findByTrackId(String trackId);
}
