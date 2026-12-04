
def classify_experience(years):
    """
    Classify candidates based on their years of experience.

    This function will be used by the deployment Spark job.
    """

    if years is None:
        return "Unknown"

    if years < 2:
        return "Junior"

    elif years < 5:
        return "Mid-Level"

    else:
        return "Senior"
