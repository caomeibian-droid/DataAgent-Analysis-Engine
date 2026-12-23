import java.sql.*;
import java.util.*;
import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
public class TableScopeVerification {
 public static void main(String[] args) throws Exception {
  try(Connection c=DriverManager.getConnection(args[0],"root","root")) {
   Set<String> tables=new HashSet<>();
   try(var s=c.createStatement();var rs=s.executeQuery("SELECT table_name FROM public.agent_datasource_tables WHERE agent_datasource_id=1")){while(rs.next())tables.add(rs.getString(1));}
   String schema;
   try(var s=c.createStatement();var rs=s.executeQuery("SELECT database_name FROM public.datasource WHERE id=3")){rs.next();schema=rs.getString(1);}
   var policy=new SqlSafetyPolicy();
   for(String sql:List.of("SELECT COUNT(*) FROM product_db.orders","SELECT COUNT(*) FROM product_db.orders o JOIN product_db.users u ON o.user_id=u.id","SELECT COUNT(*) FROM product_db.orders o JOIN public.agent a ON o.id=a.id","SELECT COUNT(*) FROM public.agent","SELECT COUNT(*) FROM product_db.ORDERS","SELECT COUNT(*) FROM PRODUCT_DB.ORDERS","SELECT COUNT(*) FROM product_db.\"orders\"","SELECT COUNT(*) FROM product_db.\"ORDERS\"","SELECT COUNT(*) FROM `PRODUCT_DB`.`ORDERS`","SELECT COUNT(*) FROM `product_db`.`orders`")){
    var error=policy.validate(SqlUtil.parseGeneratedSql(sql,"h2"),schema,tables,args[0]);
    System.out.println("SQL="+sql+"; policy="+error);
    if(error.isEmpty()){try(var s=c.createStatement();var rs=s.executeQuery(sql)){rs.next();System.out.println("JDBC result="+rs.getObject(1));}}
    else System.out.println("JDBC skipped by verification harness (not Graph evidence)");
   }
  }
 }
}