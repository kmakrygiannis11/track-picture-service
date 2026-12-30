package com.example.trackpicture.picture;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;

public interface PictureRebuildRepository extends Repository<PictureRebuild, String> {

    /**
     * Records that the rebuild has started, unless it is already recorded.
     *
     * <p>A single PostgreSQL statement, so it is safe when several instances call it at the same moment:
     * the primary key lets only one insert through, and the others wait for it to commit and then insert
     * nothing.
     *
     * @return 1 if this call recorded the rebuild, 0 if it was already recorded
     */
    @Modifying
    @Query(value = """
            insert into picture_rebuild (rebuild_id, started_at)
            values (:rebuildId, now())
            on conflict do nothing
            """, nativeQuery = true)
    int registerIfNew(String rebuildId);
}
