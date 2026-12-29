package demo.restore;

import static demo.restore.TenantData.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@ConditionalOnProperty(name="worker.enabled",havingValue="true")
class RestoreWorker {
    private final JdbcTemplate db;
    private final TenantData data;
    private final boolean crash;

    RestoreWorker(JdbcTemplate db,TenantData data,@Value("${worker.crash-before-commit:false}") boolean crash) {
        this.db=db;
        this.data=data;
        this.crash=crash;
    }

    @Scheduled(fixedDelay=250)
    @Transactional
    public void process() {
        var jobs=db.queryForList("""
            select tenant,id,mode from restore_job where state='QUEUED'
            order by created_at limit 1 for update skip locked
            """);
        if (jobs.isEmpty()) return;
        String tenant=(String)jobs.getFirst().get("tenant");
        UUID job=(UUID)jobs.getFirst().get("id");
        data.lock(tenant);
        boolean strict="STRICT".equals(jobs.getFirst().get("mode"));
        var staged=db.queryForList("""
            select * from stage where tenant=? and job=?
            order by case kind when 'project' then 1 when 'task' then 2 else 3 end,id
            """,tenant,job);
        boolean conflict=false;
        // Parents precede children. Propagate the original blocker through unselected tasks too.
        var blocked=new HashMap<String,String>();
        for (var row:staged) {
            String id=(String)row.get("id");
            String blocker=blocked.get((String)row.get("parent"));
            if (!Boolean.TRUE.equals(row.get("selected"))) {
                if (strict && !"comment".equals(row.get("kind"))) {
                    Live live=data.live(tenant,id);
                    if (blocker!=null) blocked.put(id,blocker);
                    else if (!"UNCHANGED".equals(row.get("decision")) || live==null || live.deleted()
                            || !Objects.equals(row.get("observed"),live.item().version())) blocked.put(id,id);
                }
                continue;
            }
            String result=blocker==null ? restore(tenant,row) : "BLOCKED_ANCESTOR";
            if (!result.equals("RESTORED")) {
                conflict=true;
                if (strict) blocked.put(id,blocker==null ? id : blocker);
            }
            db.update("update stage set outcome=?,blocked_by=? where tenant=? and job=? and id=?",
                      result,blocker,tenant,job,id);
            if (crash) Runtime.getRuntime().halt(74);
        }
        db.update("update restore_job set state=? where tenant=? and id=?",conflict?"DONE_WITH_CONFLICTS":"DONE",tenant,job);
    }

    private String restore(String tenant,Map<String,Object> row) {
        String id=(String)row.get("id"), kind=(String)row.get("kind"), parent=(String)row.get("parent");
        if (parent!=null) {
            Live ancestor=data.live(tenant,parent);
            if (ancestor==null || ancestor.deleted() || !ancestor.item().kind().equals(requiredParent(kind))) return "MISSING_PARENT";
        }
        int changed;
        if (row.get("observed")==null) {
            changed=db.update("insert into item(tenant,id,kind,parent,content) values(?,?,?,?,?) on conflict do nothing",
                    tenant,id,kind,parent,row.get("content"));
        } else {
            changed=db.update("""
                update item set content=?,deleted=false,version=nextval('record_revision')
                where tenant=? and id=? and version=?
                """,row.get("content"),tenant,id,row.get("observed"));
        }
        return changed==1 ? "RESTORED" : "VERSION_CONFLICT";
    }
}
