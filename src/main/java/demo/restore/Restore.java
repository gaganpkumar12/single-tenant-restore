package demo.restore;

import static demo.restore.TenantData.*;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

@RestController
class Restore {
    final TenantData data;
    final JdbcTemplate db;
    Restore(TenantData data,JdbcTemplate db) { this.data=data; this.db=db; }
    enum Mode { BEST_EFFORT, STRICT }
    record Selection(Set<String> ids, Mode mode) {
        Selection { if (mode == null) mode = Mode.BEST_EFFORT; }
    }

    @PostMapping("/restores")
    @Transactional
    public Map<String,Object> stage(@RequestHeader("Authorization") String auth,@RequestBody Snapshot snap) {
        String tenant=data.tenant(auth);
        check(tenant.equals(snap.tenant()),HttpStatus.FORBIDDEN,"Snapshot belongs to a different tenant");
        check(snap.format()==1 && snap.items()!=null && snap.items().size()<=10000,HttpStatus.BAD_REQUEST,"Invalid snapshot format or size");
        Map<String,Item> byId=new HashMap<>();
        for (Item row:snap.items()) {
            validate(row);
            check(row.version()>0 && byId.put(row.id(),row)==null,HttpStatus.BAD_REQUEST,"Duplicate ID or missing version");
        }
        for (Item row:snap.items()) {
            if (row.parent()==null) continue;
            Item parent=byId.get(row.parent());
            check(parent!=null && parent.kind().equals(requiredParent(row.kind())),HttpStatus.BAD_REQUEST,"Invalid staged reference: "+row.id());
        }
        data.lock(tenant);
        UUID job=UUID.randomUUID();
        db.update("insert into restore_job(tenant,id) values(?,?)",tenant,job);
        for (Item row:snap.items()) {
            Live live=data.live(tenant,row.id());
            db.update("""
                insert into stage(tenant,job,id,kind,parent,content,snapshot_version,observed,decision,reviewed_content,reviewed_deleted)
                values(?,?,?,?,?,?,?,?,?,?,?)
                """,tenant,job,row.id(),row.kind(),row.parent(),row.content(),row.version(),
                    live==null ? null : live.item().version(),decision(row,live),
                    live==null ? null : live.item().content(),live==null ? null : live.deleted());
        }
        return detail(auth,job);
    }

    private String decision(Item row,Live live) {
        if (live==null) return "RESTORE";
        Item current=live.item();
        if (!current.kind().equals(row.kind()) || !Objects.equals(current.parent(),row.parent())) return "CONFLICT";
        if (current.content().equals(row.content())) return live.deleted() ? "RESTORE" : "UNCHANGED";
        return current.version()>row.version() ? "CONFLICT" : "RESTORE";
    }

    @GetMapping("/restores/{job}")
    public Map<String,Object> detail(@RequestHeader("Authorization") String auth,@PathVariable UUID job) {
        String tenant=data.tenant(auth);
        var rows=db.queryForList("select id,state,mode from restore_job where tenant=? and id=?",tenant,job);
        check(!rows.isEmpty(),HttpStatus.NOT_FOUND,"Unknown restore");
        var result=rows.getFirst();
        result.put("diff",db.queryForList("""
            select s.id,s.kind,s.parent,s.content as snapshot_content,s.snapshot_version,s.observed as reviewed_version,
              s.reviewed_content,s.reviewed_deleted,i.version as current_version,
              i.content as current_content,i.deleted as currently_deleted,s.decision,s.selected,s.outcome,s.blocked_by
            from stage s left join item i on i.tenant=s.tenant and i.id=s.id
            where s.tenant=? and s.job=? order by s.kind,s.id
            """,tenant,job));
        return result;
    }

    @PostMapping("/restores/{job}/apply")
    @Transactional
    public Map<String,Object> apply(@RequestHeader("Authorization") String auth,@PathVariable UUID job,@RequestBody Selection selection) {
        String tenant=data.tenant(auth);
        data.lock(tenant);
        check(selection.ids()!=null && !selection.ids().isEmpty(),HttpStatus.BAD_REQUEST,"Select records to restore");
        var rows=db.queryForList("select state,mode from restore_job where tenant=? and id=?",tenant,job);
        check(!rows.isEmpty(),HttpStatus.NOT_FOUND,"Unknown restore");
        if (!rows.getFirst().get("state").equals("DRAFT")) {
            var selected=db.queryForList("select id from stage where tenant=? and job=? and selected",String.class,tenant,job);
            check(rows.getFirst().get("mode").equals(selection.mode().name()) && new HashSet<>(selected).equals(selection.ids()),HttpStatus.CONFLICT,"Selection already fixed");
            return detail(auth,job);
        }
        for (String id:selection.ids()) {
            check(db.update("update stage set selected=true where tenant=? and job=? and id=? and decision='RESTORE'",
                    tenant,job,id)==1,HttpStatus.CONFLICT,"Record unavailable for restore: "+id);
        }
        int missing=db.queryForObject("""
            select count(*) from stage s join stage p on p.tenant=s.tenant and p.job=s.job and p.id=s.parent
            left join item i on i.tenant=p.tenant and i.id=p.id
            where s.tenant=? and s.job=? and s.selected and not p.selected
              and (i.id is null or i.deleted or i.kind<>p.kind)
            """,Integer.class,tenant,job);
        check(missing==0,HttpStatus.CONFLICT,"Select the missing ancestors as well");
        db.update("update restore_job set state='QUEUED',mode=? where tenant=? and id=?",selection.mode().name(),tenant,job);
        return detail(auth,job);
    }
}
