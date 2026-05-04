// ============================================
// SCALA LIST CREATION - Complete Guide
// ============================================

object ListExamples {
  def main(args: Array[String]): Unit = {
    
    // ==========================================
    // 1. BASIC LIST CREATION
    // ==========================================
    
    // Using List() constructor
    val list1 = List(1, 2, 3, 4, 5)
    
    // Using :: (cons) operator
    val list2 = 1 :: 2 :: 3 :: Nil
    
    // Using :: with existing list
    val list3 = 0 :: list1  // Prepends 0 to list1
    
    println("Basic Lists:")
    println(s"list1: $list1")
    println(s"list2: $list2")
    println(s"list3: $list3")
    
    // ==========================================
    // 2. LIST WITH DIFFERENT TYPES
    // ==========================================
    
    // String list
    val names = List("Alice", "Bob", "Charlie")
    
    // Mixed types (using Any)
    val mixed = List(1, "hello", 3.14, true)
    
    // Tuple list
    val pairs = List((1, "one"), (2, "two"), (3, "three"))
    
    // Case class list
    case class Person(name: String, age: Int)
    val people = List(
      Person("Alice", 25),
      Person("Bob", 30),
      Person("Charlie", 35)
    )
    
    println("\nTyped Lists:")
    println(s"names: $names")
    println(s"people: $people")
    
    // ==========================================
    // 3. RANGE LISTS
    // ==========================================
    
    // Using Range
    val range1 = (1 to 5).toList        // List(1, 2, 3, 4, 5)
    val range2 = (1 until 5).toList     // List(1, 2, 3, 4)
    val range3 = (5 to 1 by -1).toList // List(5, 4, 3, 2, 1)
    
    // Using List.range()
    val range4 = List.range(1, 6)       // List(1, 2, 3, 4, 5)
    val range5 = List.range(1, 10, 2)   // List(1, 3, 5, 7, 9)
    
    println("\nRange Lists:")
    println(s"(1 to 5): $range1")
    println(s"(1 until 5): $range2")
    println(s"(5 to 1 by -1): $range3")
    println(s"List.range(1, 6): $range4")
    
    // ==========================================
    // 4. LIST WITH FILL & TABULATE
    // ==========================================
    
    // Fill with same value
    val filled = List.fill(5)("Hello")  // List(Hello, Hello, Hello, Hello, Hello)
    
    // Fill with nested lists
    val grid = List.fill(3, 3)(0)        // List(List(0, 0, 0), List(0, 0, 0), List(0, 0, 0))
    
    // Tabulate (generate based on index)
    val squared = List.tabulate(5)(n => n * n)  // List(0, 1, 4, 9, 16)
    val letters = List.tabulate(5)(n => ('a' + n).toChar)  // List(a, b, c, d, e)
    
    println("\nFill & Tabulate:")
    println(s"""List.fill(5)("Hello"): $filled""")
    println(s"List.tabulate(5)(n => n * n): $squared")
    
    // ==========================================
    // 5. FROM OTHER COLLECTIONS
    // ==========================================
    
    // From Array
    val arr = Array(1, 2, 3)
    val fromArray = arr.toList
    
    // From Set
    val set = Set(1, 2, 3, 3, 3)  // Duplicates removed
    val fromSet = set.toList
    
    // From Map
    val map = Map("a" -> 1, "b" -> 2, "c" -> 3)
    val keys = map.keys.toList
    val values = map.values.toList
    val pairs2 = map.toList
    
    // From String
    val chars = "hello".toList  // List(h, e, l, l, o)
    
    // From Option
    val opt = Some(42)
    val fromOpt = opt.toList  // List(42)
    
    println("\nFrom Other Collections:")
    println(s"Array to List: $fromArray")
    println(s"Map keys: $keys")
    println(s"String chars: $chars")
    
    // ==========================================
    // 6. EMPTY LIST
    // ==========================================
    
    val empty1 = Nil
    val empty2 = List()
    val empty3 = List.empty[String]
    
    println("\nEmpty Lists:")
    println(s"Nil: $empty1")
    println(s"List(): $empty2")
    
    // ==========================================
    // 7. LIST COMPREHENSIONS (for-yield)
    // ==========================================
    
    // Simple comprehension
    val doubled = for (n <- List(1, 2, 3, 4, 5)) yield n * 2
    // List(2, 4, 6, 8, 10)
    
    // With filter
    val evens = for (n <- 1 to 10 if n % 2 == 0) yield n
    // List(2, 4, 6, 8, 10)
    
    // Nested comprehension
    val pairs2d = for {
      x <- 1 to 3
      y <- 1 to 3
    } yield (x, y)
    // List((1,1), (1,2), (1,3), (2,1), (2,2), (2,3), (3,1), (3,2), (3,3))
    
    // With conditions
    val withCondition = for {
      x <- 1 to 5
      y <- 1 to 5
      if x != y
    } yield (x, y)
    
    println("\nList Comprehensions:")
    println(s"Doubled: $doubled")
    println(s"Evens: $evens")
    
    // ==========================================
    // 8. FUNCTIONAL LIST CREATION
    // ==========================================
    
    // Using map
    val numbers = List(1, 2, 3, 4, 5)
    val strings = numbers.map(_.toString)  // List("1", "2", "3", "4", "5")
    
    // Using filter
    val odds = numbers.filter(_ % 2 != 0)   // List(1, 3, 5)
    
    // Using flatMap
    val expanded = numbers.flatMap(n => List(n, n * 10))
    // List(1, 10, 2, 20, 3, 30, 4, 40, 5, 50)
    
    // Using foldLeft to build list
    val reversed = numbers.foldLeft(List.empty[Int])((acc, n) => n :: acc)
    // List(5, 4, 3, 2, 1)
    
    // Using scanLeft
    val runningSum = numbers.scanLeft(0)(_ + _).tail
    // List(1, 3, 6, 10, 15)
    
    println("\nFunctional Creation:")
    println(s"map to strings: $strings")
    println(s"filter odds: $odds")
    println(s"flatMap: $expanded")
    
    // ==========================================
    // 9. SPARK DATAFRAME TO LIST (for your project)
    // ==========================================
    /*
    import org.apache.spark.sql.SparkSession
    
    val spark = SparkSession.builder().appName("Test").master("local[*]").getOrCreate()
    
    // Create DataFrame and convert to List
    val df = spark.createDataFrame(Seq(
      (1, "Alice"),
      (2, "Bob")
    )).toDF("id", "name")
    
    // Convert DataFrame rows to List
    val rowList = df.collect().toList
    
    // Convert to case class list
    case class User(id: Int, name: String)
    val userList = df.as[User].collect().toList
    */
    
    // ==========================================
    // 10. COMMON LIST METHODS
    // ==========================================
    
    val nums = List(1, 2, 3, 4, 5)
    
    // Accessing elements
    val first = nums.head          // 1
    val rest = nums.tail           // List(2, 3, 4, 5)
    val second = nums(1)           // 2 (index starts at 0)
    val last = nums.last           // 5
    
    // Safe access
    val firstOpt = nums.headOption // Some(1)
    val safeLast = if (nums.nonEmpty) Some(nums.last) else None
    
    // Size
    val length = nums.length       // 5
    val isEmpty = nums.isEmpty     // false
    val nonEmpty = nums.nonEmpty   // true
    
    // Slicing
    val slice = nums.slice(1, 4)   // List(2, 3, 4)
    val take3 = nums.take(3)       // List(1, 2, 3)
    val drop2 = nums.drop(2)       // List(3, 4, 5)
    val takeRight = nums.takeRight(2)  // List(4, 5)
    
    // Reversing
    val reversed2 = nums.reverse   // List(5, 4, 3, 2, 1)
    
    println("\nList Methods:")
    println(s"head: $first, tail: $rest, last: $last")
    println(s"length: $length, slice(1,4): $slice")
    
    // ==========================================
    // 11. MODIFYING LISTS (Immutable - Returns New List)
    // ==========================================
    
    val original = List(1, 2, 3)
    
    // Add elements
    val appended = original :+ 4           // List(1, 2, 3, 4)
    val prepended = 0 +: original          // List(0, 1, 2, 3)
    val combined = original ++ List(4, 5)  // List(1, 2, 3, 4, 5)
    
    // Remove elements
    val removed = original.filter(_ != 2) // List(1, 3)
    val removedFirst = original.tail        // List(2, 3)
    val removedLast = original.init       // List(1, 2)
    
    // Update element
    val updated = original.updated(1, 20)  // List(1, 20, 3)
    
    println("\nModifying Lists:")
    println(s"original: $original")
    println(s"appended :+ 4: $appended")
    println(s"prepended 0 +: : $prepended")
    println(s"updated(1, 20): $updated")
    
    // ==========================================
    // 12. AGGREGATION & FOLDING
    // ==========================================
    
    val numbers2 = List(1, 2, 3, 4, 5)
    
    val sum = numbers2.sum                    // 15
    val product = numbers2.product            // 120
    val max = numbers2.max                    // 5
    val min = numbers2.min                    // 1
    val avg = sum.toDouble / numbers2.length  // 3.0
    
    // Using foldLeft
    val sumFold = numbers2.foldLeft(0)(_ + _)  // 15
    val productFold = numbers2.foldLeft(1)(_ * _)  // 120
    
    // Using reduce
    val sumReduce = numbers2.reduce(_ + _)    // 15
    
    // String concatenation
    val words = List("Hello", " ", "World")
    val sentence = words.foldLeft("")(_ + _)   // "Hello World"
    
    println("\nAggregation:")
    println(s"sum: $sum, product: $product, max: $max, min: $min")
    
    // ==========================================
    // 13. ZIPPING LISTS
    // ==========================================
    
    val listA = List(1, 2, 3)
    val listB = List("a", "b", "c")
    
    // Zip into tuples
    val zipped = listA.zip(listB)  // List((1,a), (2,b), (3,c))
    
    // Zip with index
    val withIndex = listB.zipWithIndex  // List((a,0), (b,1), (c,2))
    
    // Unzip
    val (numbers3, letters2) = zipped.unzip
    
    // ZipAll (with default for unequal lengths)
    val short = List(1, 2)
    val long = List("a", "b", "c", "d")
    val zipAll = short.zipAll(long, 0, "default")
    // List((1,a), (2,b), (0,c), (0,d))
    
    println("\nZipping:")
    println(s"zipped: $zipped")
    println(s"zipWithIndex: $withIndex")
    
    // ==========================================
    // 14. SORTING
    // ==========================================
    
    val unsorted = List(5, 2, 8, 1, 9)
    
    val sorted = unsorted.sorted                    // List(1, 2, 5, 8, 9)
    val sortedDesc = unsorted.sorted.reverse        // List(9, 8, 5, 2, 1)
    val sortBy = unsorted.sortBy(-_)                // Descending
    
    // Custom sorting with case class
    val people2 = List(
      Person("Bob", 30),
      Person("Alice", 25),
      Person("Charlie", 35)
    )
    val byAge = people2.sortBy(_.age)           // Sorted by age
    val byName = people2.sortBy(_.name)         // Sorted by name
    
    println("\nSorting:")
    println(s"sorted: $sorted")
    println(s"by age: $byAge")
    
    // ==========================================
    // 15. PARTITIONING & GROUPING
    // ==========================================
    
    val nums3 = List(1, 2, 3, 4, 5, 6)
    
    // Partition (split into two)
    val (evens2, odds2) = nums3.partition(_ % 2 == 0)
    // evens2: List(2, 4, 6), odds2: List(1, 3, 5)
    
    // GroupBy
    val byMod3 = nums3.groupBy(_ % 3)
    // Map(1 -> List(1, 4), 2 -> List(2, 5), 0 -> List(3, 6))
    
    // Span (split at condition)
    val (lessThan4, greaterOrEqual4) = nums3.span(_ < 4)
    // List(1, 2, 3), List(4, 5, 6)
    
    // SplitAt (split at index)
    val (left, right) = nums3.splitAt(3)
    // List(1, 2, 3), List(4, 5, 6)
    
    println("\nPartitioning:")
    println(s"partition even/odd: (evens: $evens2, odds: $odds2)")
    
    // ==========================================
    // QUICK REFERENCE
    // ==========================================
    println("\n" + "="*50)
    println("QUICK REFERENCE")
    println("="*50)
    println("""
    | CREATE:
    |   val list = List(1, 2, 3)
    |   val list = 1 :: 2 :: 3 :: Nil
    |   val list = (1 to 5).toList
    |   val list = List.fill(5)("x")
    |   val list = List.tabulate(5)(n => n * 2)
    |
    | ADD:
    |   list :+ element        // append
    |   element +: list        // prepend
    |   list1 ++ list2         // concatenate
    |
    | ACCESS:
    |   list.head              // first
    |   list.last              // last
    |   list(index)            // by index
    |   list(0)                // first element
    |
    | MODIFY:
    |   list.updated(index, value)
    |   list.filter(condition)
    |   list.map(transform)
    |   list.sorted
    |
    | INFO:
    |   list.length
    |   list.isEmpty
    |   list.contains(x)
    |""".stripMargin)
  }
}
