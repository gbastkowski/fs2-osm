package fs2.osm
package postgres

import cats.effect.*
import cats.implicits.*
import doobie.*
import doobie.implicits.*
import weaver.*
import com.opentable.db.postgres.embedded.EmbeddedPostgres
import org.testcontainers.utility.DockerImageName

object WaterFeatureSpec extends IOSuite {
  import WaterFeature.*
  import Schema.*

  override type Res = Transactor[IO]
  override def sharedResource: Resource[IO, Res] = {
    // embedded PostGIS per suite, same as HighwayFeatureSpec; no local DB needed
    val conn = Resource.make(IO(EmbeddedPostgres
      .builder()
      .setImage(DockerImageName.parse("postgis/postgis"))
      .start()
      .getPostgresDatabase()
      .getConnection()))(c => IO(c.close()))
    for
      c  <- conn
      xa  = Transactor.fromConnection[IO](c, logHandler = Option.empty)
      _  <- Resource.eval(Fragment.const(WaterFeature.tableDefinitions.head.drop).update.run.transact(xa))
      _  <- Resource.eval(Fragment.const(WaterFeature.tableDefinitions.head.create).update.run.transact(xa))
    yield xa
  }

  test("simple waters from ways") { xa =>
    for summary <- WaterFeature.run(xa).compile.toList
    yield expect(summary.head == ("waters", 2418))
  }
}
