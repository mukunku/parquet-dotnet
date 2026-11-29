using System.Collections.Generic;
using System.Linq;
using Parquet.Schema;

namespace Parquet.Serialization.Dremel;

/// <summary>
/// Maps a column's definition levels from the file to the class schema when the class is more nullable than the file,
/// e.g. a required string or struct in the file read into a class, which the class serializer makes optional. Reading
/// required data into a nullable property is always safe: the file simply has no nulls at those levels.
/// </summary>
static class DefinitionLevelMap {

    /// <summary>
    /// Returns map[fileLevel] = classLevel, or null when the class can't hold the file's data: different nesting, or
    /// the file can be null at a level where the class can't.
    /// </summary>
    public static int[]? Create(ParquetSchema fileSchema, DataField fileField, ParquetSchema classSchema, DataField classField) {
        Field[] filePath = fileField.BuildClrPath(fileSchema).ToArray();
        Field[] classPath = classField.BuildClrPath(classSchema).ToArray();
        if(filePath.Length != classPath.Length)
            return null;

        // every step that increments the class's definition level, in path order, and whether the file has it too
        var classSteps = new List<bool>();
        int fileDl = 0, fileRl = 0, classDl = 0, classRl = 0;
        for(int i = 0; i < filePath.Length; i++) {
            Field f = filePath[i], c = classPath[i];
            int fileRepeated = f.MaxRepetitionLevel - fileRl, classRepeated = c.MaxRepetitionLevel - classRl;
            int fileOptional = f.MaxDefinitionLevel - fileDl - fileRepeated;
            int classOptional = c.MaxDefinitionLevel - classDl - classRepeated;
            if(fileRepeated != classRepeated || fileOptional > classOptional)
                return null;

            // an optional group comes before its repeated child (e.g. LIST), so optional steps go first
            for(int s = 0; s < classOptional; s++)
                classSteps.Add(s < fileOptional);
            for(int s = 0; s < classRepeated; s++)
                classSteps.Add(true);

            fileDl = f.MaxDefinitionLevel; fileRl = f.MaxRepetitionLevel;
            classDl = c.MaxDefinitionLevel; classRl = c.MaxRepetitionLevel;
        }

        // File level d means the file's first d steps are defined and the next one is not. Steps only the class has are
        // required in the file, so they are defined whenever the step before them is: the class level is the number of
        // class steps before the file's next step.
        int[] map = new int[fileField.MaxDefinitionLevel + 1];
        int d = 0;
        for(int i = 0; i < classSteps.Count; i++) {
            if(classSteps[i])
                map[d++] = i;
        }
        map[d] = classSteps.Count;
        return map;
    }
}
