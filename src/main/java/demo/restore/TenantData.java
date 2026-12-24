package demo.restore;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
class TenantData {
    record Item(String id, String kind, String parent, String content, long version) {}
    record Snapshot(int format, String tenant, List<Item> items) {}
    record Live(Item item, boolean deleted) {}
    static final RowMapper<Item> ITEM = (r,i)->new Item(r.getString("id"),r.getString("kind"),
            r.getString("parent"),r.getString("content"),r.getLong("version"));
    final JdbcTemplate db;
    private final String tokenA, tokenB;

    TenantData(JdbcTemplate db, @Value("${TENANT_A_TOKEN:local-demo-a}") String tokenA,
               @Value("${TENANT_B_TOKEN:local-demo-b}") String tokenB) {
        this.db=db;
        this.tokenA=tokenA;
        this.tokenB=tokenB;
        if (tokenA.isBlank() || tokenB.isBlank() || tokenA.equals(tokenB)) throw new IllegalArgumentException("Set distinct tenant tokens");
    }

    static void check(boolean ok, HttpStatus status, String message) {
        if (!ok) throw new ResponseStatusException(status,message);
    }

    String tenant(String auth) {
        if (("Bearer "+tokenA).equals(auth)) return "A";
        if (("Bearer "+tokenB).equals(auth)) return "B";
        throw new ResponseStatusException(HttpStatus.UNAUTHORIZED,"Invalid tenant credential");
    }

    void lock(String tenant) {
        db.queryForList("select pg_advisory_xact_lock(hashtextextended(?,0))",tenant);
    }

    static void validate(Item item) {
        check(item!=null && item.id!=null && item.id.matches("[A-Za-z0-9_-]{1,100}")
                && item.kind!=null && Set.of("project","task","comment").contains(item.kind)
                && item.content!=null && !item.content.isBlank() && item.content.length()<=10000
                && item.version>=0 && (item.kind.equals("project") == (item.parent==null)),
                HttpStatus.BAD_REQUEST,"Invalid record");
    }

    static String requiredParent(String kind) {
        return switch(kind) { case "task" -> "project"; case "comment" -> "task"; default -> null; };
    }

    Live live(String tenant,String id) {
        return db.query("select * from item where tenant=? and id=?",
                (r,n)->new Live(ITEM.mapRow(r,n),r.getBoolean("deleted")),tenant,id).stream().findFirst().orElse(null);
    }

    @GetMapping("/snapshot")
    public Snapshot export(@RequestHeader("Authorization") String auth) {
        String tenant=tenant(auth);
        return new Snapshot(1,tenant,db.query("select * from item where tenant=? and not deleted order by id", ITEM,tenant));
    }

    @PutMapping("/items")
    @Transactional
    public Item write(@RequestHeader("Authorization") String auth,@RequestBody Item item) {
        String tenant=tenant(auth);
        validate(item);
        lock(tenant);
        if (item.parent!=null) {
            Live parent=live(tenant,item.parent);
            check(parent!=null && !parent.deleted && parent.item.kind.equals(requiredParent(item.kind)),
                    HttpStatus.CONFLICT,"Missing parent of required type");
        }
        Live prior=live(tenant,item.id);
        if (prior==null) {
            check(item.version==0,HttpStatus.CONFLICT,"Unknown revision");
            db.update("insert into item(tenant,id,kind,parent,content) values(?,?,?,?,?)",
                    tenant,item.id,item.kind,item.parent,item.content);
        } else {
            check(!prior.deleted && prior.item.version==item.version && prior.item.kind.equals(item.kind)
                    && Objects.equals(prior.item.parent,item.parent), HttpStatus.CONFLICT,"Record changed or identity differs");
            db.update("update item set content=?,version=nextval('record_revision') where tenant=? and id=?",
                    item.content,tenant,item.id);
        }
        return live(tenant,item.id).item;
    }

    @DeleteMapping("/items/{id}")
    @Transactional
    public void delete(@RequestHeader("Authorization") String auth,@PathVariable String id,@RequestParam long version) {
        String tenant=tenant(auth);
        lock(tenant);
        Live row=live(tenant,id);
        check(row!=null && !row.deleted && row.item.version==version,HttpStatus.CONFLICT,"Record changed or missing");
        db.update("""
            with recursive subtree(id) as (
              select id from item where tenant=? and id=? and not deleted
              union all select i.id from item i join subtree p on p.id=i.parent where i.tenant=? and not i.deleted
            ) update item set deleted=true,version=nextval('record_revision') where tenant=? and id in (select id from subtree)
            """,tenant,id,tenant,tenant);
    }
}
